from collections import defaultdict
from datetime import datetime, timedelta, timezone
from flask import Blueprint, jsonify, current_app, request
from flask_jwt_extended import jwt_required, get_jwt_identity
import logging
import math
import re
import spotipy
import uuid

from redis.exceptions import RedisError, WatchError
from rq import Retry

from ..spotify_integration import get_valid_spotify_token, spotify_personal_features_enabled
from ..services.entitlements import is_plus_user
from ..utils.timestamp_cursor import parse_timestamp_cursor
from ..services.taste_wall import build_taste_wall_payload
from ..utils.api import get_int_arg, internal_error, json_error, rate_limit
from ..utils.cache import invalidate_after_write, invalidate_spotify_view_caches
from ..utils.jobs import SPOTIFY_IMPORT_QUEUE, create_queue, enqueue_job, fetch_job
from ..utils.perf import now_ms, elapsed_ms, log_perf
from ..services.spotify_import import import_spotify_history
from ..services.taste_profile import recompute_taste_profile, safe_recompute_taste_profile

logger = logging.getLogger(__name__)
bp = Blueprint("spotify_data", __name__)
SPOTIFY_SYNC_JOB = "src.jobs.spotify_sync.run_spotify_sync_job"
SPOTIFY_SYNC_MAX_PAGES = 20


class SpotifySyncCoverageLimit(Exception):
    """The bounded sync did not finish this library section."""


def _get_repos():
    return current_app.extensions["repositories"]


def _require_plus_user(user):
    if not is_plus_user(user):
        return jsonify({"message": "SongBox Plus es requerido para esta función.", "code": "plus_required"}), 403
    return None


def _spotify_id_from_uri_or_url(value):
    if not value:
        return None
    if value.startswith("spotify:track:"):
        return value.rsplit(":", 1)[-1]
    if "/track/" in value:
        return value.split("/track/", 1)[-1].split("?", 1)[0]
    return value


def _spotify_pages(sp, first_page):
    page = first_page or {}
    for page_number in range(SPOTIFY_SYNC_MAX_PAGES):
        if not page:
            return
        yield page.get("items") or []
        if not page.get("next"):
            return
        if page_number + 1 == SPOTIFY_SYNC_MAX_PAGES:
            raise SpotifySyncCoverageLimit("Spotify library page budget exhausted")
        page = sp.next(page)


def _spotify_retry_after(error):
    headers = error.headers or {}
    raw = next((value for key, value in headers.items() if key.lower() == "retry-after"), None)
    try:
        seconds = int(raw)
    except (TypeError, ValueError):
        seconds = 30
    return min(86400, max(1, seconds))


def _sync_cooldown_key(user_id):
    return f"spotify:sync:cooldown:{user_id}"


def _remaining_sync_cooldown(cache, user_id):
    until = cache.get(_sync_cooldown_key(user_id)) if cache else None
    return max(0, math.ceil(until - datetime.now(timezone.utc).timestamp())) if until else 0


def _parse_datetime(value):
    if isinstance(value, datetime):
        return value
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _next_sync_at(user):
    last_sync = _parse_datetime(user.get("last_spotify_sync_at"))
    if not last_sync:
        return None
    return last_sync + timedelta(hours=24)


def _should_skip_spotify_sync(user, force=False):
    if force:
        return False
    next_sync = _next_sync_at(user)
    return bool(next_sync and datetime.now(timezone.utc) < next_sync)


def _image_url(images):
    return (images or [{}])[0].get("url")


def _track_payload(track):
    album = track.get("album") or {}
    artists = track.get("artists") or []
    return {
        "spotifyId": track.get("id"),
        "name": track.get("name"),
        "image": _image_url(album.get("images")),
        "artist": ", ".join([artist.get("name", "") for artist in artists if artist.get("name")]),
        "album": album.get("name"),
        "spotifyUrl": (track.get("external_urls") or {}).get("spotify"),
        "popularity": track.get("popularity"),
        "durationMs": track.get("duration_ms"),
        "explicit": track.get("explicit"),
    }


def _album_payload(album):
    artists = album.get("artists") or []
    return {
        "spotifyId": album.get("id"),
        "name": album.get("name"),
        "image": _image_url(album.get("images")),
        "artist": ", ".join([artist.get("name", "") for artist in artists if artist.get("name")]),
        "spotifyUrl": (album.get("external_urls") or {}).get("spotify"),
        "releaseDate": album.get("release_date"),
        "albumType": album.get("album_type"),
        "totalTracks": album.get("total_tracks"),
    }


def _artist_payload(artist):
    return {
        "spotifyId": artist.get("id"),
        "name": artist.get("name"),
        "image": _image_url(artist.get("images")),
        "spotifyUrl": (artist.get("external_urls") or {}).get("spotify"),
        "genres": artist.get("genres") or [],
        "popularity": artist.get("popularity"),
        "followers": (artist.get("followers") or {}).get("total"),
    }


def _persist_sync_page(repos, user_id, signal_type, entity_type, signals, strength, on_saved):
    catalog = {}
    for payload, _metadata, _occurred_at in signals:
        track_id = payload.get("spotifyId")
        if not track_id:
            continue
        catalog.setdefault(track_id, {
            "entity_type": entity_type,
            "spotify_id": track_id,
            "name": payload.get("name") or track_id,
            "image": payload.get("image"),
            "artist": payload.get("artist"),
            "album": payload.get("album"),
            "spotify_url": payload.get("spotifyUrl"),
            "metadata": payload,
        })
    if catalog:
        # Insert catalog entries once per page, without replacing richer metadata.
        repos.music_entities.insert_discovered_entities(list(catalog.values()))

    for payload, metadata, occurred_at in signals:
        track_id = payload.get("spotifyId")
        if not track_id:
            continue
        if signal_type == "recent_play":
            parsed = _parse_datetime(occurred_at)
            if not parsed or not re.search(r"(?:Z|[+-][0-9]{2}:[0-9]{2})$", str(occurred_at)):
                continue
        repos.music_signals.upsert(
            user_id, "spotify_api", signal_type, entity_type,
            entity_id=track_id, spotify_id=track_id, strength=strength, occurred_at=occurred_at,
            metadata={**payload, **metadata},
        )
        on_saved()


def _sync_lock_key(user_id):
    return f"songbox:jobs:spotify-sync:v1:{user_id}"


def _serialize_sync_job(job):
    if not job:
        return None
    status = job.get_status(refresh=True)
    payload = {
        "jobId": job.id,
        "status": status,
        "userId": job.meta.get("user_id") if job.meta else None,
        "createdAt": job.created_at.isoformat() if job.created_at else None,
        "startedAt": job.started_at.isoformat() if job.started_at else None,
        "endedAt": job.ended_at.isoformat() if job.ended_at else None,
    }
    if status == "finished":
        payload["result"] = job.result
    if status == "failed":
        payload["code"] = "spotify_sync_failed"
        payload["error"] = "No se pudo sincronizar Spotify. Intenta de nuevo."
    return payload


def _enqueue_spotify_sync(user, user_identity, force=False):
    queue = create_queue(current_app.config.get("REDIS_URL"), name="spotify")
    if not queue:
        return None

    user_id = str(user["_id"])
    lock_key = _sync_lock_key(user_id)
    for _attempt in range(8):
        try:
            with queue.connection.pipeline() as pipe:
                pipe.watch(lock_key)
                existing_id = pipe.get(lock_key)
                if existing_id:
                    existing = queue.fetch_job(existing_id.decode() if isinstance(existing_id, bytes) else existing_id)
                    if (
                        existing and existing.func_name == SPOTIFY_SYNC_JOB
                        and str((existing.meta or {}).get("user_id")) == user_id
                        and existing.get_status(refresh=True) in {"queued", "started", "deferred", "scheduled"}
                    ):
                        return existing

                job = queue.create_job(
                    SPOTIFY_SYNC_JOB,
                    args=(user_identity, force),
                    ttl=900,
                    timeout=900,
                    result_ttl=3600,
                    failure_ttl=86400,
                    retry=Retry(max=3, interval=[60, 180, 600]),
                    meta={"user_id": user_id},
                )
                # RQ puts its queue and job writes on the same Redis transaction
                # as the pointer. A competing request retries rather than enqueues.
                queue.enqueue_job(job, pipeline=pipe)
                pipe.set(lock_key, job.id, ex=7200)
                pipe.execute()
                return job
        except WatchError:
            continue
    raise RedisError("Spotify sync enqueue was contended")


def perform_spotify_sync(repos, user_identity, cache=None, force=False):
    if not spotify_personal_features_enabled():
        return {"skipped": True, "code": "spotify_personal_features_disabled"}
    user = repos.users.find_by_identity(user_identity)
    if not user:
        raise ValueError("Usuario no encontrado.")

    if _should_skip_spotify_sync(user, force=force):
        next_sync = _next_sync_at(user)
        return {
            "message": "Spotify sync skipped; recent sync is still fresh.",
            "skipped": True,
            "lastSpotifySyncAt": user.get("last_spotify_sync_at"),
            "nextSpotifySyncAt": next_sync.isoformat() if next_sync else None,
        }

    access_token = get_valid_spotify_token(user_identity, repos.users)
    if not access_token:
        raise PermissionError("Por favor, reconecta Spotify.")

    # Don't hold a request/worker sleeping in Spotipy's hidden Retry-After loop.
    sp = spotipy.Spotify(auth=access_token, requests_timeout=15, retries=0, status_retries=0)
    user_id = user["_id"]
    cache = cache if cache is not None else current_app.extensions.get("cache")
    processed = defaultdict(int)
    outcomes = {}
    retry_after = 0
    stop_reason = None
    snapshot = repos.spotify_sync_snapshots.create(user_id, "spotify_full_sync")
    snapshot_id = snapshot.get("id") or snapshot.get("_id")

    def section(name, operation):
        nonlocal retry_after, stop_reason
        if stop_reason:
            outcomes[name] = {"status": "skipped", "code": stop_reason}
            return
        try:
            operation()
            outcomes[name] = {"status": "completed"}
        except SpotifySyncCoverageLimit:
            outcomes[name] = {"status": "partial", "code": "spotify_page_limit"}
        except spotipy.exceptions.SpotifyException as error:
            if error.http_status == 429:
                retry_after = _spotify_retry_after(error)
                stop_reason = "spotify_rate_limited"
            elif error.http_status == 401:
                stop_reason = "spotify_reconnect_required"
            code = stop_reason or ("spotify_section_not_permitted" if error.http_status == 403 else "spotify_section_unavailable")
            outcomes[name] = {"status": "failed", "code": code}
            logger.warning("Spotify sync section=%s code=%s status=%s", name, code, error.http_status)
        except Exception:
            outcomes[name] = {"status": "failed", "code": "spotify_section_unavailable"}
            logger.exception("Spotify sync section failed: %s", name)

    def profile():
        repos.spotify_profiles.upsert_for_user(user_id, sp.current_user())
        processed["profile"] += 1

    def items(name, signal_type, entity_type, strength, fetch, convert, *, paginated=False):
        def sync_items():
            def on_saved():
                processed[name] += 1
            first_page = fetch() or {}
            pages = _spotify_pages(sp, first_page) if paginated else (first_page.get("items") or [],)
            for page in pages:
                records = [convert(item) for item in page if isinstance(item, dict)]
                _persist_sync_page(repos, user_id, signal_type, entity_type, records, strength, on_saved)
        section(name, sync_items)

    section("profile", profile)
    for time_range, strength in (("short_term", 0.82), ("medium_term", 0.72), ("long_term", 0.62)):
        items(f"top_tracks_{time_range}", "top_track", "song", strength,
              lambda: sp.current_user_top_tracks(limit=50, time_range=time_range),
              lambda item: (_track_payload(item), {"timeRange": time_range}, None))
        items(f"top_artists_{time_range}", "top_artist", "artist", strength,
              lambda: sp.current_user_top_artists(limit=50, time_range=time_range),
              lambda item: (_artist_payload(item), {"timeRange": time_range}, None))

    items("recently_played", "recent_play", "song", 0.25,
          lambda: sp.current_user_recently_played(limit=50),
          lambda item: (_track_payload(item.get("track") or {}),
                        {"playedAt": item.get("played_at"), "context": item.get("context")}, item.get("played_at")))
    items("saved_tracks", "saved_track", "song", 0.68,
          lambda: sp.current_user_saved_tracks(limit=50),
          lambda item: (_track_payload(item.get("track") or {}), {"addedAt": item.get("added_at")}, item.get("added_at")),
          paginated=True)
    items("saved_albums", "saved_album", "album", 0.72,
          lambda: sp.current_user_saved_albums(limit=50),
          lambda item: (_album_payload(item.get("album") or {}), {"addedAt": item.get("added_at")}, item.get("added_at")),
          paginated=True)
    items("followed_artists", "followed_artist", "artist", 0.76,
          lambda: sp.current_user_followed_artists(limit=50).get("artists", {}),
          lambda item: (_artist_payload(item), {}, None), paginated=True)

    count = sum(processed.values())
    failures = {key: outcome["code"] for key, outcome in outcomes.items() if outcome["status"] != "completed"}
    previous_sync = _parse_datetime(user.get("last_spotify_sync_at"))
    last_sync_at = previous_sync.isoformat() if previous_sync else None
    if not failures:
        status = "completed"
        last_sync_at = datetime.now(timezone.utc).isoformat()
        repos.spotify_sync_snapshots.complete(snapshot_id, count)
        repos.users.update_by_id(user_id, {"$set": {"last_spotify_sync_at": last_sync_at}})
    else:
        status = "partial" if count or any(row["status"] == "completed" for row in outcomes.values()) else "failed"
        error_codes = ",".join(sorted(set(failures.values())))
        repos.spotify_sync_snapshots.record_incomplete(snapshot_id, status, count, error_codes)

    if count or status == "completed":
        user = repos.users.find_by_id(user_id) or user
        safe_recompute_taste_profile(repos, user, logger)
        invalidate_spotify_view_caches(cache, user_id, email=user.get("email"), operation="Spotify sync")
    if cache and retry_after:
        invalidate_after_write("Spotify sync cooldown", lambda: cache.set(
            _sync_cooldown_key(user_id), datetime.now(timezone.utc).timestamp() + retry_after, ttl=retry_after,
        ))

    result = {
        "message": {
            "completed": "Spotify sync completed.",
            "partial": "Spotify se sincronizó parcialmente. Intenta de nuevo para completar.",
            "failed": "No se pudo sincronizar Spotify.",
        }[status],
        "syncStatus": status,
        "processed": dict(processed),
        "sections": outcomes,
        "lastSpotifySyncAt": last_sync_at,
    }
    if stop_reason:
        result["code"] = stop_reason
    if retry_after:
        result["retryAfterSeconds"] = retry_after
    return result


@bp.route("/spotify/sync", methods=["POST"])
@jwt_required()
@rate_limit(10)
def spotify_sync():
    try:
        repos = _get_repos()
        user_identity = get_jwt_identity()
        user = repos.users.find_by_identity(user_identity)
        if not user:
            return jsonify({"message": "Usuario no encontrado."}), 404

        cache = current_app.extensions.get("cache")
        cooldown = _remaining_sync_cooldown(cache, user["_id"])
        if cooldown:
            error, status_code = json_error(
                "Spotify limitó temporalmente la sincronización. Intenta más tarde.",
                429, code="spotify_rate_limited", retryAfterSeconds=cooldown,
            )
            error.headers["Retry-After"] = str(cooldown)
            return error, status_code

        force = request.args.get("force") == "true"
        if _should_skip_spotify_sync(user, force=force):
            next_sync = _next_sync_at(user)
            return jsonify({
                "message": "Spotify sync skipped; recent sync is still fresh.",
                "skipped": True,
                "lastSpotifySyncAt": user.get("last_spotify_sync_at"),
                "nextSpotifySyncAt": next_sync.isoformat() if next_sync else None,
            }), 200

        production = current_app.config.get("IS_PRODUCTION", False)
        # Do not refresh provider tokens or run sync in a production web process.
        connected = bool(user.get("spotify_access_token")) if production else bool(
            get_valid_spotify_token(user_identity, repos.users)
        )
        if not connected:
            return json_error("Por favor, reconecta Spotify.", 409, code="spotify_reconnect_required")

        try:
            job = _enqueue_spotify_sync(user, user_identity, force=force)
            if job:
                return jsonify({"message": "Spotify sync queued.", "queued": True, **_serialize_sync_job(job)}), 202
        except RedisError:
            logger.exception("Spotify sync queue unavailable")
            return json_error("La sincronización de Spotify no está disponible. Intenta de nuevo.", 503, code="spotify_queue_unavailable")
        if production:
            return json_error("La sincronización de Spotify no está disponible. Intenta de nuevo.", 503, code="spotify_queue_unavailable")

        result = perform_spotify_sync(repos, user_identity, cache=cache, force=force)
        response = jsonify(result)
        if result.get("retryAfterSeconds"):
            response.headers["Retry-After"] = str(result["retryAfterSeconds"])
        if result.get("syncStatus") == "failed":
            if result.get("code") == "spotify_reconnect_required":
                return response, 409
            return response, 429 if result.get("code") == "spotify_rate_limited" else 503
        return response, 200

    except spotipy.exceptions.SpotifyException as error:
        if error.http_status in (401, 403):
            return json_error("Por favor, reconecta Spotify.", 409, code="spotify_reconnect_required")
        logger.exception("Spotify sync failed")
        return jsonify({"message": error.msg or "Spotify sync failed."}), error.http_status or 500
    except PermissionError as error:
        return json_error(str(error), 409, code="spotify_reconnect_required")
    except ValueError as error:
        return jsonify({"message": str(error)}), 404
    except Exception:
        logger.exception("Error during Spotify sync")
        return internal_error("Error al sincronizar Spotify.")


@bp.route("/spotify/sync/status/<job_id>", methods=["GET"])
@jwt_required()
@rate_limit(60)
def spotify_sync_status(job_id):
    repos = _get_repos()
    user = repos.users.find_by_identity(get_jwt_identity())
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404

    job = fetch_job(current_app.config.get("REDIS_URL"), job_id)
    if not job or job.func_name != SPOTIFY_SYNC_JOB:
        return jsonify({"message": "Sync job not found."}), 404
    if str((job.meta or {}).get("user_id")) != str(user["_id"]):
        return jsonify({"message": "No autorizado."}), 403
    return jsonify(_serialize_sync_job(job)), 200


@bp.route("/spotify/import/status/<job_id>", methods=["GET"])
@jwt_required()
@rate_limit(60)
def spotify_import_status(job_id):
    repos = _get_repos()
    user = repos.users.find_basic_by_identity(get_jwt_identity())
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404

    job = fetch_job(current_app.config.get("REDIS_URL"), job_id)
    if not job or job.func_name != "src.jobs.spotify_import.run_spotify_import_job":
        return jsonify({"message": "Import job not found."}), 404

    if str((job.meta or {}).get("user_id")) != str(user["_id"]):
        return jsonify({"message": "No autorizado."}), 403

    status = "finished" if job.is_finished else "failed" if job.is_failed else "queued" if job.is_queued else "started"
    payload = {"jobId": job.id, "status": status, "userId": user["_id"]}
    if job.is_finished and job.result:
        payload.update(job.result)
    elif job.is_failed and job.exc_info:
        payload["message"] = "Error al importar tu historial de Spotify."
    return jsonify(payload), 200


@bp.route("/spotify/import", methods=["POST"])
@jwt_required()
@rate_limit(4)
def spotify_import():
    repos = _get_repos()
    user = repos.users.find_basic_by_identity(get_jwt_identity())
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404
    plus_error = _require_plus_user(user)
    if plus_error:
        return plus_error

    upload = request.files.get("file")
    if not upload:
        return jsonify({"message": "Sube un archivo .zip o .json de Spotify."}), 400

    try:
        mode = request.args.get("mode", "replace")
        if mode not in ("replace", "merge") or not upload.filename or not upload.filename.lower().endswith((".zip", ".json")):
            return jsonify({"message": "Archivo o modo de importación inválido."}), 400

        upload.stream.seek(0, 2)
        size = upload.stream.tell()
        upload.stream.seek(0)
        if size > current_app.config["SPOTIFY_IMPORT_MAX_CONTENT_LENGTH"]:
            return jsonify({"message": "El historial de Spotify es demasiado grande."}), 413

        redis_url = current_app.config.get("REDIS_URL")
        queue = create_queue(redis_url, name=SPOTIFY_IMPORT_QUEUE) if redis_url else None

        if queue:
            from ..jobs.spotify_import import run_spotify_import_job

            storage = current_app.extensions["supabase"]
            bucket = current_app.config["SPOTIFY_IMPORT_BUCKET"]
            storage_path = f"{user['_id']}/{uuid.uuid4().hex}"
            storage.upload_storage_stream(bucket, storage_path, upload.stream,
                                          upload.content_type or "application/octet-stream", size)
            try:
                job = enqueue_job(
                    queue,
                    run_spotify_import_job,
                    str(user["_id"]),
                    upload.filename,
                    storage_path,
                    mode,
                    ttl=3600,
                    job_timeout=1800,
                    result_ttl=3600,
                    failure_ttl=86400,
                    meta={"user_id": str(user["_id"])},
                )
                if not job:
                    raise RuntimeError("Import job could not be queued")
            except Exception:
                storage.delete_storage(bucket, storage_path)
                raise
            return jsonify({"message": "Importación en proceso.", "jobId": job.id}), 202

        if redis_url or current_app.config["IS_PRODUCTION"]:
            return jsonify({"message": "Servicio de importación temporalmente no disponible."}), 503

        result = import_spotify_history(
            repos,
            user["_id"],
            filename=upload.filename,
            file_bytes=upload.stream,
            mode=mode,
        )
        safe_recompute_taste_profile(repos, user, logger)
        invalidate_spotify_view_caches(
            current_app.extensions.get("cache"), user["_id"], email=user.get("email"), operation="Spotify import",
        )
        return jsonify({"message": "Importación completada.", **result}), 201
    except ValueError as error:
        return jsonify({"message": str(error)}), 400
    except Exception:
        logger.exception("Spotify import failed")
        return internal_error("Error al importar tu historial de Spotify.")


@bp.route("/premium/listening-dashboard", methods=["GET"])
@jwt_required()
@rate_limit(60)
def premium_listening_dashboard():
    repos = _get_repos()
    user = repos.users.find_basic_by_identity(get_jwt_identity())
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404
    plus_error = _require_plus_user(user)
    if plus_error:
        return plus_error

    cache = current_app.extensions.get("cache")
    cache_key = f"premium_dashboard:{user['_id']}"
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        return jsonify(cached), 200

    latest_import = repos.spotify_import_batches.latest_completed_for_user(user["_id"])
    summary = (latest_import or {}).get("summary") or {}
    signals = repos.music_signals.list_for_user(user["_id"], limit=5000, source="spotify_import", signal_type="imported_play")
    songbox_signals = repos.music_signals.list_for_user(user["_id"], limit=500, source="songbox")

    recent = []
    for signal in signals[:10]:
        metadata = signal.get("metadata") or {}
        recent.append({
            "spotifyId": signal.get("spotify_id"),
            "name": metadata.get("name"),
            "artist": metadata.get("artist"),
            "album": metadata.get("album"),
            "playedAt": str(signal.get("occurred_at") or ""),
        })

    rated_ids = {_spotify_id_from_uri_or_url(signal.get("spotify_id") or signal.get("entity_id")) for signal in songbox_signals if signal.get("signal_type") == "rating"}
    imported_ids = {_spotify_id_from_uri_or_url(signal.get("spotify_id") or signal.get("entity_id")) for signal in signals}
    overlap_count = len(rated_ids.intersection(imported_ids))

    payload = {
        "isPlus": True,
        "hasImport": bool(latest_import),
        "latestImport": latest_import,
        "summary": summary,
        "recentPlays": recent,
        "songboxContrast": {
            "ratedImportedSongs": overlap_count,
            "ratedSongs": len(rated_ids),
            "importedSongsSample": len(imported_ids),
        },
    }
    if cache:
        cache.set(cache_key, payload, ttl=300)
    return jsonify(payload), 200


@bp.route("/premium/taste-profile", methods=["GET"])
@jwt_required()
@rate_limit(60)
def premium_taste_profile():
    repos = _get_repos()
    user = repos.users.find_basic_by_identity(get_jwt_identity())
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404
    plus_error = _require_plus_user(user)
    if plus_error:
        return plus_error

    cache = current_app.extensions.get("cache")
    cache_key = f"premium_taste_profile:{user['_id']}"
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        return jsonify(cached), 200

    profile = repos.taste_profiles.get_for_user(user["_id"])
    if not profile:
        profile = recompute_taste_profile(repos, user)
    next_sync = _next_sync_at(user)
    payload = {
        "isPlus": True,
        "profile": profile,
        "sync": {
            "lastSpotifySyncAt": user.get("last_spotify_sync_at"),
            "nextSpotifySyncAt": next_sync.isoformat() if next_sync else None,
            "canSyncNow": not _should_skip_spotify_sync(user),
        },
    }
    if cache:
        cache.set(cache_key, payload, ttl=300)
    return jsonify(payload), 200


@bp.route("/premium/taste-profile/recompute", methods=["POST"])
@jwt_required()
@rate_limit(10)
def premium_taste_profile_recompute():
    repos = _get_repos()
    user = repos.users.find_basic_by_identity(get_jwt_identity())
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404
    plus_error = _require_plus_user(user)
    if plus_error:
        return plus_error
    profile = recompute_taste_profile(repos, user)
    invalidate_spotify_view_caches(
        current_app.extensions.get("cache"), user["_id"], email=user.get("email"), operation="taste profile recompute",
    )
    return jsonify({"message": "Taste profile recalculado.", "profile": profile}), 200


@bp.route("/taste/wall", methods=["GET"])
@jwt_required()
@rate_limit(80)
def taste_wall():
    started = now_ms()
    repos = _get_repos()
    user = repos.users.find_basic_by_identity(get_jwt_identity())
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404

    limit = get_int_arg("limit", default=50, minimum=10, maximum=200)
    cursor = request.args.get("cursor")
    try:
        parse_timestamp_cursor(cursor)
    except (ValueError, OverflowError):
        return json_error("Cursor inválido.", 400, code="invalid_cursor")
    cache = current_app.extensions.get("cache")
    cache_key = f"taste_wall:{user['_id']}:v2:{limit}:cursor:{cursor or 'first'}"
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        log_perf("taste_wall", duration_ms=elapsed_ms(started), cache_hit=True)
        return jsonify(cached), 200

    payload = build_taste_wall_payload(repos, user["_id"], limit=limit, cursor=cursor)
    if cache:
        cache.set(cache_key, payload, ttl=120)
    log_perf("taste_wall", duration_ms=elapsed_ms(started), cache_hit=False,
             count=len(payload["recentItems"]), has_more=payload["hasMore"])
    return jsonify(payload), 200
