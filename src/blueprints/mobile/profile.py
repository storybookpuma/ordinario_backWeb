from collections import Counter
from datetime import datetime, timedelta, timezone

from flask import current_app, jsonify
from flask_jwt_extended import jwt_required

from ...services.entitlements import is_plus_user
from ...utils.timestamp_cursor import encode_timestamp_cursor
from ...utils.api import internal_error, rate_limit
from ...utils.cache import MOBILE_CACHE_VERSION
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
    last_sync = _parse_datetime(user.get("last_spotify_sync_at"))
    next_sync = last_sync + timedelta(hours=24) if last_sync else None
    is_connected = bool(user.get("spotify_refresh_token") or user.get("spotify_access_token"))
    can_sync_now = is_connected and (not next_sync or datetime.now(timezone.utc) >= next_sync)
    return {
        "lastSpotifySyncAt": user.get("last_spotify_sync_at"),
        "nextSpotifySyncAt": next_sync.isoformat() if next_sync else None,
        "canSyncNow": can_sync_now,
    }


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
        "name": metadata.get("name") or metadata.get("album") or signal.get("entityId"),
        "image": metadata.get("image"),
        "artist": metadata.get("artist"),
        "source": signal.get("source"),
        "signalType": signal.get("signalType"),
    }


def _build_taste_wall_payload(repos, user_id, limit=50, cursor=None):
    rows = repos.music_signals.recent_for_user_cursor(user_id, limit=limit + 1, cursor=cursor)
    page_rows = rows[:limit]
    normalized = [_normalize_signal(signal) for signal in page_rows]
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

    next_cursor = None
    if len(rows) > limit and page_rows:
        next_cursor = encode_timestamp_cursor(page_rows[-1]["occurred_at"], page_rows[-1]["id"])

    return {
        "currentEra": current_era,
        "totalSignals": len(normalized),
        "dominantType": top_type.capitalize() + "s" if top_type else "None yet",
        "pinnedItems": pinned,
        "recentItems": recent,
        "sourceCounts": dict(Counter(signal.get("source") for signal in normalized if signal.get("source"))),
        "nextCursor": next_cursor,
        "hasMore": bool(next_cursor),
    }


def _build_mobile_profile_payload(repos, user):
    user_id = str(user["_id"])
    favorites = repos.favorites.list_for_user(user)
    following_ids = (user.get("following") or [])[:12]
    following_users = repos.users.find_many_by_ids(following_ids) if following_ids else []
    return {
        "user": {
            "id": user_id,
            "username": user.get("username"),
            "profile_picture": user.get("profile_picture"),
            "plan": user.get("plan", "free"),
            "lastSpotifySyncAt": user.get("last_spotify_sync_at"),
        },
        "favorites": favorites,
        "tasteWall": _build_taste_wall_payload(repos, user_id, limit=50),
        "followingUsers": following_users,
        "stats": {
            "favorites": len(favorites),
            "following": len(user.get("following") or []),
        },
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
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        log_perf("mobile_profile", duration_ms=elapsed_ms(started), cache_hit=True)
        return jsonify(cached), 200

    try:
        payload = _build_mobile_profile_payload(repos, user)
        if cache:
            cache.set(cache_key, payload, ttl=180)
        log_perf("mobile_profile", duration_ms=elapsed_ms(started), cache_hit=False)
        return jsonify(payload), 200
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
    if not is_plus_user(user):
        return jsonify({"isPlus": False, "message": "Plus requerido."}), 403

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
            "isPlus": True,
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
