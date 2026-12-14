from copy import deepcopy
from datetime import datetime, timedelta, timezone

from flask import current_app, jsonify
from flask_jwt_extended import jwt_required

from ...services.catalog_cards import enrich_saved_favorites
from ...spotify_integration import spotify_personal_features_enabled
from ...services.profile_counts import build_profile_counts
from ...services.taste_wall import build_taste_wall_payload
from ...utils.api import internal_error, rate_limit
from ...utils.cache import MOBILE_CACHE_VERSION
from ...utils.catalog_market import get_catalog_market
from ...utils.perf import elapsed_ms, log_perf, now_ms
from ...utils.session import get_basic_user, get_cache, get_repositories, get_session_user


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


def _spotify_sync_state(user):
    if not spotify_personal_features_enabled():
        return {"lastSpotifySyncAt": None, "nextSpotifySyncAt": None, "canSyncNow": False}
    last_sync = _parse_datetime(user.get("last_spotify_sync_at"))
    next_sync = last_sync + timedelta(hours=24) if last_sync else None
    is_connected = bool(user.get("spotify_refresh_token") or user.get("spotify_access_token"))
    can_sync_now = is_connected and (not next_sync or datetime.now(timezone.utc) >= next_sync)
    return {
        "lastSpotifySyncAt": user.get("last_spotify_sync_at"),
        "nextSpotifySyncAt": next_sync.isoformat() if next_sync else None,
        "canSyncNow": can_sync_now,
    }


def _build_mobile_profile_payload(repos, user):
    user_id = str(user["_id"])
    favorites = repos.favorites.list_for_user(user)
    following_ids = (user.get("following") or [])[:12]
    following_users = repos.users.find_many_by_ids(following_ids) if following_ids else []
    try:
        ratings = repos.ratings.profile_ratings(user_id)
    except Exception:
        current_app.logger.warning("Profile rating summary unavailable")
        ratings = None
    return {
        "ratingSummary": ratings if isinstance(ratings, dict) else None,
        "user": {
            "id": user_id,
            "username": user.get("username"),
            "profile_picture": user.get("profile_picture"),
            "plan": user.get("plan", "free"),
            "lastSpotifySyncAt": (user.get("last_spotify_sync_at")
                                  if spotify_personal_features_enabled() else None),
        },
        "favorites": favorites,
        "tasteWall": (build_taste_wall_payload(repos, user_id, profile_preview=True)
                      if spotify_personal_features_enabled() else None),
        "followingUsers": following_users,
        "stats": build_profile_counts(repos, user_id),
        "sync": _spotify_sync_state(user),
    }


@jwt_required()
@rate_limit(120)
def mobile_profile_me():
    started = now_ms()
    repos = get_repositories()
    user = get_session_user(repos)
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404

    cache = get_cache()
    cache_key = f"mobile:profile:{MOBILE_CACHE_VERSION}:{user['_id']}"
    def response(payload):
        favorites = enrich_saved_favorites(payload["favorites"], repos, cache, get_catalog_market())
        return jsonify({**payload, "favorites": favorites}), 200

    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        if not spotify_personal_features_enabled():
            cached = deepcopy(cached)
            cached["tasteWall"] = None
            cached["sync"] = {"lastSpotifySyncAt": None, "nextSpotifySyncAt": None, "canSyncNow": False}
            if "user" in cached:
                cached["user"]["lastSpotifySyncAt"] = None
        log_perf("mobile_profile", duration_ms=elapsed_ms(started), cache_hit=True)
        return response(cached)

    try:
        payload = _build_mobile_profile_payload(repos, user)
        if cache:
            cache.set(cache_key, payload, ttl=180)
        log_perf("mobile_profile", duration_ms=elapsed_ms(started), cache_hit=False)
        return response(payload)
    except Exception:
        current_app.logger.exception("Error loading mobile profile")
        return internal_error("Error al cargar perfil.")


@jwt_required()
@rate_limit(90)
def mobile_premium_insights():
    repos = get_repositories()
    user = get_basic_user(repos)
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404

    cache = get_cache()
    cache_key = f"mobile:premium:{MOBILE_CACHE_VERSION}:{user['_id']}:insights"
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        return jsonify(cached), 200

    try:
        latest_import = repos.spotify_import_batches.latest_completed_for_user(user["_id"])
        summary = (latest_import or {}).get("summary") or {}
        profile = repos.taste_profiles.get_for_user(user["_id"])
        payload = {
            "hasImport": bool(latest_import),
            "latestImport": latest_import,
            "summary": summary,
            "recentPlays": [],
            "songboxContrast": {
                "ratedImportedSongs": (profile or {}).get("songbox_vs_spotify_score", {}).get("overlapCount", 0),
                "ratedSongs": (profile or {}).get("rating_bias", {}).get("ratingCount", 0),
                "importedSongsSample": summary.get("uniqueTracks") or summary.get("processedPlays") or 0,
            },
            "tasteProfile": profile,
            "sync": _spotify_sync_state(user),
            "source": "read_model",
        }
        if cache:
            cache.set(cache_key, payload, ttl=300)
        return jsonify(payload), 200
    except Exception:
        current_app.logger.exception("Error loading mobile premium insights")
        return internal_error("Error al cargar insights.")
