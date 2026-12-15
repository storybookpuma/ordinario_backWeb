import hmac
import os

from flask import current_app, jsonify, request

from ...services.music_catalog import (
    get_spotify_app_token,
    is_incomplete_entity,
    resolve_music_entity,
)
from ...spotify_integration import spotify_personal_features_enabled
from ...utils.api import internal_error, json_error, rate_limit
from ...utils.cache import invalidate_mobile_entity_public_cache, mobile_home_cache_key
from ...utils.catalog_market import get_catalog_market
from ...utils.jobs import create_queue, enqueue_job, stable_job_id
from ...utils.session import get_cache, get_repositories
from .home import build_mobile_home


def _backfill_authorized():
    secret = os.getenv("BACKFILL_SECRET")
    provided = request.headers.get("X-Backfill-Secret")
    return bool(secret and provided and hmac.compare_digest(secret, provided))


def _candidate_incomplete_rows(repos, scan_limit):
    rows = []
    for entity_type in ("song", "album", "artist"):
        for row in repos.music_entities.recent_by_type(entity_type, limit=scan_limit):
            if is_incomplete_entity(row, entity_type, row.get("spotify_id")):
                rows.append(row)
    return rows


@rate_limit(10)
def mobile_backfill_entities():
    if not _backfill_authorized():
        return jsonify({"message": "No autorizado."}), 403

    if not spotify_personal_features_enabled():
        return json_error("La escritura permanente del catálogo está deshabilitada.", 503, code="catalog_backfill_disabled")

    repos = get_repositories()
    cache = get_cache()
    body = request.get_json(silent=True) or {}
    limit = max(1, min(int(body.get("limit") or 25), 75))
    scan_limit = max(limit, min(int(body.get("scanLimit") or 250), 750))
    access_token = get_spotify_app_token()
    if not access_token:
        return jsonify({"message": "Spotify app credentials unavailable."}), 503

    attempted = 0
    resolved = 0
    failed = 0
    resolved_entities = []
    try:
        for row in _candidate_incomplete_rows(repos, scan_limit):
            if attempted >= limit:
                break
            entity_type = row.get("entity_type")
            entity_id = row.get("spotify_id")
            if not entity_type or not entity_id:
                continue
            attempted += 1
            before_incomplete = is_incomplete_entity(row, entity_type, entity_id)
            updated = resolve_music_entity(
                repos,
                entity_type,
                entity_id,
                access_token=access_token,
                existing=row,
                timeout=4,
                persist=True,
            )
            after_incomplete = is_incomplete_entity(updated, entity_type, entity_id)
            if before_incomplete and not after_incomplete:
                resolved += 1
                resolved_entities.append({"entityType": entity_type, "entityId": entity_id})
                if cache:
                    invalidate_mobile_entity_public_cache(cache, entity_type, entity_id)
            else:
                failed += 1

        if cache and resolved:
            cache.delete_prefix("mobile:home:v")
        return jsonify({
            "attempted": attempted,
            "resolved": resolved,
            "failed": failed,
            "resolvedEntities": resolved_entities[:20],
        }), 200
    except Exception:
        current_app.logger.exception("Error backfilling music entities")
        return internal_error("Error al completar metadata.")


@rate_limit(10)
def mobile_refresh_artist_releases():
    if not _backfill_authorized():
        return jsonify({"message": "No autorizado."}), 403

    if not spotify_personal_features_enabled():
        return json_error("La escritura permanente del catálogo está deshabilitada.", 503, code="catalog_backfill_disabled")

    body = request.get_json(silent=True) or {}
    artist_id = str(body.get("artistId") or body.get("artist_id") or "").strip()
    force = bool(body.get("force"))
    if not artist_id:
        return json_error("artistId es requerido.", 400, code="missing_artist_id")

    queue = create_queue(current_app.config.get("REDIS_URL"), name="spotify")
    if queue:
        try:
            job = enqueue_job(
                queue,
                "src.jobs.artist_releases.refresh_artist_releases",
                artist_id,
                force=force,
                job_id=stable_job_id("artist-releases", artist_id),
                ttl=300,
                result_ttl=300,
                failure_ttl=900,
                retry_intervals=[60, 180],
            )
            return jsonify({"queued": True, "jobId": job.id, "artistId": artist_id}), 202
        except Exception:
            current_app.logger.debug("Manual artist release enqueue failed for %s", artist_id, exc_info=True)

    from ...jobs.artist_releases import refresh_artist_releases
    result = refresh_artist_releases(artist_id, force=force)
    return jsonify({"queued": False, **result}), 200


@rate_limit(10)
def mobile_prewarm():
    if not _backfill_authorized():
        return jsonify({"message": "No autorizado."}), 403

    repos = get_repositories()
    cache = get_cache()
    body = request.get_json(silent=True) or {}
    limit = max(1, min(int(body.get("limit") or 10), 50))
    users = repos.users.recent_active_sessions(limit=limit)
    warmed = 0
    failed = 0

    market = get_catalog_market()
    for user in users:
        try:
            cache_key = mobile_home_cache_key(user["_id"], market, cache=cache)
            if not spotify_personal_features_enabled():
                cache_key += ":catalog"
            if cache and cache.get(cache_key) is not None:
                warmed += 1
                continue
            payload, ttl = build_mobile_home(repos, user, user["_id"])
            if cache:
                cache.set(cache_key, {**payload, "_catalogMarket": market}, ttl=ttl)
            warmed += 1
        except Exception:
            failed += 1
            current_app.logger.exception("Failed to prewarm user home")

    return jsonify({"attempted": len(users), "warmed": warmed, "failed": failed}), 200
