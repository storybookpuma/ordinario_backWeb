from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from flask import Blueprint, jsonify, current_app, request
from flask_jwt_extended import jwt_required, get_jwt_identity
import logging
import spotipy
import uuid

from ..spotify_integration import get_valid_spotify_token
from ..services.entitlements import is_plus_user
from ..utils.timestamp_cursor import encode_timestamp_cursor, parse_timestamp_cursor
from ..utils.api import get_int_arg, internal_error, json_error, rate_limit
from ..utils.cache import invalidate_after_write, invalidate_spotify_view_caches
from ..utils.jobs import create_queue, enqueue_job, fetch_job
from ..utils.perf import now_ms, elapsed_ms, log_perf
from ..services.spotify_import import import_spotify_history
from ..services.taste_profile import recompute_taste_profile, safe_recompute_taste_profile

logger = logging.getLogger(__name__)
bp = Blueprint("spotify_data", __name__)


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


def _spotify_paged_items(sp, first_page, item_key="items"):
    page = first_page or {}
    while page:
        for item in page.get(item_key, []) or []:
            yield item
        next_url = page.get("next")
        if not next_url:
            break
        page = sp.next(page)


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


def _record_signal(repos, user_id, signal_type, entity_type, payload, strength, metadata=None, occurred_at=None):
    spotify_id = payload.get("spotifyId")
    if not spotify_id:
        return None
    try:
        repos.music_entities.upsert(
            entity_type,
            spotify_id,
            payload.get("name") or spotify_id,
            image=payload.get("image"),
            artist=payload.get("artist"),
            album=payload.get("album"),
            spotify_url=payload.get("spotifyUrl"),
            metadata=payload,
        )
    except Exception:
        logger.exception("Failed to upsert music entity")

    save_signal = getattr(repos.music_signals, "upsert", repos.music_signals.create)
    return save_signal(
        user_id,
        "spotify_api",
        signal_type,
        entity_type,
        entity_id=spotify_id,
        spotify_id=spotify_id,
        strength=strength,
        occurred_at=occurred_at,
        metadata={**payload, **(metadata or {})},
    )


def _sync_lock_key(user_id):
    return f"spotify_sync_job:{user_id}"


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
        payload["error"] = job.exc_info
    return payload


def _enqueue_spotify_sync(user, user_identity, force=False):
    queue = create_queue(current_app.config.get("REDIS_URL"), name="spotify")
    if not queue:
        return None

    user_id = str(user["_id"])
    cache = current_app.extensions.get("cache")
    existing_job_id = cache.get(_sync_lock_key(user_id)) if cache else None
    if existing_job_id:
        existing_job = fetch_job(current_app.config.get("REDIS_URL"), existing_job_id)
        if existing_job and existing_job.get_status(refresh=True) in {"queued", "started", "deferred", "scheduled"}:
            return existing_job

    job = enqueue_job(
        queue,
        "src.jobs.spotify_sync.run_spotify_sync_job",
        user_identity,
        force,
        ttl=900,
        job_timeout=900,
        result_ttl=3600,
        failure_ttl=86400,
        retry_intervals=[60, 180, 600],
        meta={"user_id": user_id, "user_identity": user_identity},
    )
    if cache:
        cache.set(_sync_lock_key(user_id), job.id, ttl=900)
    return job


def perform_spotify_sync(repos, user_identity, cache=None, force=False):
    snapshot_id = None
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

    sp = spotipy.Spotify(auth=access_token, requests_timeout=15)
    user_id = user["_id"]
    processed = defaultdict(int)
    snapshot = repos.spotify_sync_snapshots.create(user_id, "spotify_full_sync")
    snapshot_id = snapshot.get("id") or snapshot.get("_id")

    try:
        profile = sp.current_user()
        repos.spotify_profiles.upsert_for_user(user_id, profile)
        processed["profile"] += 1
    except Exception:
        logger.exception("Failed to sync Spotify profile")

    for time_range, strength in (("short_term", 0.82), ("medium_term", 0.72), ("long_term", 0.62)):
        try:
            for item in sp.current_user_top_tracks(limit=50, time_range=time_range).get("items", []):
                _record_signal(repos, user_id, "top_track", "song", _track_payload(item), strength, {"timeRange": time_range})
                processed[f"top_tracks_{time_range}"] += 1
        except Exception:
            logger.exception("Failed to sync top tracks %s", time_range)

        try:
            for item in sp.current_user_top_artists(limit=50, time_range=time_range).get("items", []):
                _record_signal(repos, user_id, "top_artist", "artist", _artist_payload(item), strength, {"timeRange": time_range})
                processed[f"top_artists_{time_range}"] += 1
        except Exception:
            logger.exception("Failed to sync top artists %s", time_range)

    try:
        for item in sp.current_user_recently_played(limit=50).get("items", []):
            track = item.get("track") or {}
            played_at = item.get("played_at")
            _record_signal(repos, user_id, "recent_play", "song", _track_payload(track), 0.25, {"playedAt": played_at, "context": item.get("context")}, played_at)
            processed["recently_played"] += 1
    except Exception:
        logger.exception("Failed to sync recently played")

    try:
        for item in _spotify_paged_items(sp, sp.current_user_saved_tracks(limit=50)):
            track = item.get("track") or {}
            _record_signal(repos, user_id, "saved_track", "song", _track_payload(track), 0.68, {"addedAt": item.get("added_at")}, item.get("added_at"))
            processed["saved_tracks"] += 1
    except Exception:
        logger.exception("Failed to sync saved tracks")

    try:
        for item in _spotify_paged_items(sp, sp.current_user_saved_albums(limit=50)):
            album = item.get("album") or {}
            _record_signal(repos, user_id, "saved_album", "album", _album_payload(album), 0.72, {"addedAt": item.get("added_at")}, item.get("added_at"))
            processed["saved_albums"] += 1
    except Exception:
        logger.exception("Failed to sync saved albums")

    try:
        page = sp.current_user_followed_artists(limit=50).get("artists", {})
        while page:
            for item in page.get("items", []) or []:
                _record_signal(repos, user_id, "followed_artist", "artist", _artist_payload(item), 0.76)
                processed["followed_artists"] += 1
            if not page.get("next"):
                break
            page = sp.next(page)
    except Exception:
        logger.exception("Failed to sync followed artists")

    now = datetime.now(timezone.utc).isoformat()
    repos.spotify_sync_snapshots.complete(snapshot_id, sum(processed.values()))
    repos.users.update_by_id(user_id, {"$set": {"last_spotify_sync_at": now}})
    user = repos.users.find_by_id(user_id) or user
    safe_recompute_taste_profile(repos, user, logger)
    cache = cache if cache is not None else current_app.extensions.get("cache")
    invalidate_spotify_view_caches(cache, user_id, email=user.get("email"), operation="Spotify sync")
    if cache:
        invalidate_after_write("Spotify sync lock release", lambda: cache.delete(_sync_lock_key(user_id)))
    return {"message": "Spotify sync completed.", "processed": dict(processed), "lastSpotifySyncAt": now}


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

        force = request.args.get("force") == "true"
        if _should_skip_spotify_sync(user, force=force):
            next_sync = _next_sync_at(user)
            return jsonify({
                "message": "Spotify sync skipped; recent sync is still fresh.",
                "skipped": True,
                "lastSpotifySyncAt": user.get("last_spotify_sync_at"),
                "nextSpotifySyncAt": next_sync.isoformat() if next_sync else None,
            }), 200

        access_token = get_valid_spotify_token(user_identity, repos.users)
        if not access_token:
            return json_error("Por favor, reconecta Spotify.", 409, code="spotify_reconnect_required")

        job = _enqueue_spotify_sync(user, user_identity, force=force)
        if job:
            return jsonify({"message": "Spotify sync queued.", "queued": True, **_serialize_sync_job(job)}), 202

        result = perform_spotify_sync(repos, user_identity, cache=current_app.extensions.get("cache"), force=force)
        return jsonify(result), 200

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
    payload = _serialize_sync_job(job)
    if not payload:
        return jsonify({"message": "Sync job not found."}), 404
    if str(payload.get("userId")) != str(user["_id"]):
        return jsonify({"message": "No autorizado."}), 403
    return jsonify(payload), 200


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
        queue = create_queue(redis_url, name="spotify") if redis_url else None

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

    signal_rows = repos.music_signals.recent_for_user_cursor(user["_id"], limit=limit + 1, cursor=cursor)
    has_more = len(signal_rows) > limit
    signals = signal_rows[:limit]
    normalized = [_normalize_signal(signal) for signal in signals]

    type_counts = Counter(signal["entityType"] for signal in normalized if signal.get("entityType") in ("song", "album", "artist"))
    top_type = type_counts.most_common(1)[0][0] if type_counts else None
    current_era = {
        "song": "Track diary era",
        "album": "Album mode",
        "artist": "Artist deep-dive era",
    }.get(top_type, "Building a taste archive")

    seen = set()
    pinned = []
    for signal in sorted(normalized, key=lambda item: item.get("strength") or 0, reverse=True):
        key = f"{signal.get('entityType')}:{signal.get('entityId')}"
        if key in seen or signal.get("entityType") not in ("song", "album", "artist"):
            continue
        seen.add(key)
        pinned.append(_signal_to_item(signal))
        if len(pinned) == 4:
            break

    recent = []
    seen_recent = set()
    for signal in normalized:
        key = f"{signal.get('entityType')}:{signal.get('entityId')}"
        if key in seen_recent or signal.get("entityType") not in ("song", "album", "artist"):
            continue
        seen_recent.add(key)
        recent.append(_signal_to_item(signal))
        if len(recent) == 6:
            break

    payload = {
        "currentEra": current_era,
        "totalSignals": len(normalized),
        "dominantType": top_type.capitalize() + "s" if top_type else "None yet",
        "pinnedItems": pinned,
        "recentItems": recent,
        "sourceCounts": dict(Counter(signal.get("source") for signal in normalized if signal.get("source"))),
        "nextCursor": encode_timestamp_cursor(signals[-1]["occurred_at"], signals[-1]["id"]) if has_more else None,
        "hasMore": has_more,
    }
    if cache:
        cache.set(cache_key, payload, ttl=120)
    log_perf("taste_wall", duration_ms=elapsed_ms(started), cache_hit=False, count=len(recent), has_more=has_more)
    return jsonify(payload), 200


def _normalize_signal(signal):
    metadata = signal.get("metadata") or {}
    return {
        "source": signal.get("source"),
        "signalType": signal.get("signalType") or signal.get("signal_type"),
        "entityType": signal.get("entityType") or signal.get("entity_type"),
        "entityId": signal.get("entityId") or signal.get("entity_id"),
        "spotifyId": signal.get("spotifyId") or signal.get("spotify_id"),
        "strength": float(signal.get("strength") or 0),
        "occurredAt": str(signal.get("occurredAt") or signal.get("occurred_at") or ""),
        "metadata": metadata,
    }


def _signal_to_item(signal):
    metadata = signal.get("metadata") or {}
    return {
        "entityType": signal.get("entityType"),
        "entityId": signal.get("entityId") or signal.get("spotifyId"),
        "name": metadata.get("name") or signal.get("entityId"),
        "image": metadata.get("image"),
        "artist": metadata.get("artist"),
        "source": signal.get("source"),
        "signalType": signal.get("signalType"),
        "strength": signal.get("strength"),
    }
