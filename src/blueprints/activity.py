import logging

from flask import Blueprint, jsonify, request
from flask_jwt_extended import jwt_required

from ..utils.api import get_int_arg, internal_error, rate_limit
from ..utils.perf import elapsed_ms, log_perf, now_ms
from ..utils.session import get_cache, get_repositories, get_session_user

bp = Blueprint("activity", __name__)
logger = logging.getLogger(__name__)


def _load_activity_page(repos, user_ids, limit, cursor):
    rows = repos.ratings.client.rpc("activity_feed", {
        "p_user_ids": user_ids,
        "p_limit": limit + 1,
        "p_before": cursor,
    })
    page = rows[:limit]
    next_cursor = page[-1]["occurred_at"] if len(rows) > limit else None
    return {
        "activities": [{
            "type": row.get("type"),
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
    cursor = request.args.get("cursor")
    repos = get_repositories()
    cache = get_cache()

    try:
        user = get_session_user(repos)
        if not user:
            return jsonify({"message": "Usuario no encontrado."}), 404

        user_id = str(user["_id"])
        user_ids = None
        feed_scope = "global"
        if scope == "personalized":
            user_ids = sorted({user_id, *user.get("following", [])})
            feed_scope = f"personalized:{user_id}"

        # Store the page before viewer-specific filtering so it can be reused safely.
        cache_key = f"activity:v2:{feed_scope}:{limit}:cursor:{cursor or 'first'}"
        payload = cache.get(cache_key)
        cache_hit = payload is not None
        if payload is None:
            payload = _load_activity_page(repos, user_ids, limit, cursor)
            cache.set(cache_key, payload, ttl=300)

        blocked = repos.users.blocked_user_ids(user_id)
        activities = [item for item in payload["activities"] if str(item.get("userId") or "") not in blocked]
        log_perf(
            "activity_feed", duration_ms=elapsed_ms(started), cache_hit=cache_hit,
            scope=scope, count=len(activities), has_more=payload["hasMore"],
        )
        return jsonify({**payload, "activities": activities}), 200
    except Exception:
        logger.exception("Error al obtener activity feed")
        return internal_error("Error al obtener el feed de actividad.")
