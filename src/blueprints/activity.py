import hashlib
import json
import logging
from datetime import datetime, timezone
from uuid import UUID

from flask import Blueprint, jsonify, request
from flask_jwt_extended import jwt_required

from ..utils.api import get_int_arg, internal_error, json_error, rate_limit
from ..utils.perf import elapsed_ms, log_perf, now_ms
from ..utils.session import get_cache, get_repositories, get_session_user

bp = Blueprint("activity", __name__)
logger = logging.getLogger(__name__)
_EVENT_KINDS = {1, 2, 3}


def _activity_timestamp(value):
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        raise ValueError("Activity cursor requires a timezone")
    return dt.astimezone(timezone.utc).isoformat()


def _activity_cursor(raw):
    if not raw:
        return None, None, None
    if len(raw) > 120:
        raise ValueError("Activity cursor too long")
    if raw.startswith("v2:"):
        timestamp, raw_kind, event_id = raw[3:].split("|")
        kind = int(raw_kind)
        if kind not in _EVENT_KINDS:
            raise ValueError("Unknown activity type")
        return _activity_timestamp(timestamp), kind, str(UUID(event_id))
    # Clients can still finish a page started by the original timestamp cursor.
    return _activity_timestamp(raw), None, None


def _load_activity_page(repos, user_ids, blocked, limit, anchor):
    before, before_kind, before_id = anchor
    rows = repos.ratings.client.rpc("activity_feed_page", {
        "p_user_ids": user_ids,
        "p_excluded_user_ids": blocked,
        "p_limit": limit + 1,
        "p_before": before,
        "p_before_kind": before_kind,
        "p_before_id": before_id,
    })
    page = rows[:limit]
    next_cursor = None
    if len(rows) > limit:
        last = page[-1]
        next_cursor = f"v2:{last['occurred_at']}|{last['event_kind']}|{last['event_id']}"
    return {
        "activities": [{
            "type": row.get("type"),
            "activityId": f"{row['type']}:{row['event_id']}",
            "entityType": row.get("entity_type"),
            "entityId": row.get("entity_id"),
            "userId": row.get("user_id"),
            "commentId": row.get("comment_id"),
            "username": row.get("username") or "Usuario",
            "userPhoto": row.get("user_photo"),
            "text": row.get("text"),
            "rating": row.get("rating"),
            "name": row.get("name"),
            "image": row.get("image"),
            "artist": row.get("artist"),
            "timestamp": row.get("occurred_at"),
        } for row in page],
        "nextCursor": next_cursor,
        "hasMore": bool(next_cursor),
    }


@bp.route("/activity", methods=["GET"])
@jwt_required()
@rate_limit(60)
def activity_feed():
    started = now_ms()
    limit = get_int_arg("limit", 20, minimum=1, maximum=50)
    scope = request.args.get("scope", "global").strip()
    try:
        anchor = _activity_cursor(request.args.get("cursor"))
    except (ValueError, OverflowError):
        return json_error("Cursor de actividad inválido.", 400, code="invalid_cursor")
    repos = get_repositories()
    cache = get_cache()

    try:
        user = get_session_user(repos)
        if not user:
            return jsonify({"message": "Usuario no encontrado."}), 404

        user_id = str(user["_id"])
        user_ids = None
        if scope == "personalized":
            user_ids = sorted({user_id, *(str(uid) for uid in (user.get("following") or []) if uid)})
        blocked = sorted(repos.users.blocked_user_ids(user_id))
        # Pages are already filtered by SQL when cached. Only requests with identical
        # follow and block sets, limit, and canonical cursor may share the payload.
        digest = hashlib.sha256(json.dumps([user_ids, blocked, limit, anchor]).encode()).hexdigest()
        cache_key = f"activity:v3:{digest}"
        payload = cache.get(cache_key) if cache else None
        cache_hit = payload is not None
        if payload is None:
            payload = _load_activity_page(repos, user_ids, blocked, limit, anchor)
            if cache:
                cache.set(cache_key, payload, ttl=300)

        log_perf(
            "activity_feed", duration_ms=elapsed_ms(started), cache_hit=cache_hit,
            scope=scope, count=len(payload["activities"]), has_more=payload["hasMore"],
        )
        return jsonify(payload), 200
    except Exception:
        logger.exception("Error al obtener activity feed")
        return internal_error("Error al obtener el feed de actividad.")
