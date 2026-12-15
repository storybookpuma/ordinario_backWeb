import logging

from flask import Blueprint, current_app, jsonify, request
from flask_jwt_extended import get_jwt_identity, jwt_required
from marshmallow import ValidationError

from ..utils.api import get_int_arg, get_json_body, get_string_field, internal_error, rate_limit

logger = logging.getLogger(__name__)
bp = Blueprint("notifications", __name__)


def _get_repos():
    return current_app.extensions["repositories"]


def _find_basic_user(repos, identity):
    finder = getattr(repos.users, "find_basic_by_identity", None) or getattr(repos.users, "find_basic_by_email", repos.users.find_by_email)
    return finder(identity)


@bp.route("/notifications", methods=["GET"])
@jwt_required()
@rate_limit(80)
def list_notifications():
    try:
        repos = _get_repos()
        user = _find_basic_user(repos, get_jwt_identity())
        if not user:
            return jsonify({"message": "Usuario no encontrado."}), 404

        limit = get_int_arg("limit", 20, minimum=1, maximum=50)
        cursor = request.args.get("cursor")
        rows = repos.notifications.list_for_user(user["_id"], cursor=cursor, limit=limit + 1)
        has_more = len(rows) > limit
        rows = rows[:limit]
        next_cursor = rows[-1]["createdAt"] if has_more and rows else None
        return jsonify({
            "notifications": rows,
            "unreadCount": repos.notifications.unread_count(user["_id"]),
            "nextCursor": next_cursor,
            "hasMore": has_more,
        }), 200

    except ValidationError:
        raise
    except Exception:
        logger.exception("Error al obtener notificaciones")
        return internal_error("Error al obtener notificaciones.")


@bp.route("/notifications/read", methods=["POST"])
@jwt_required()
@rate_limit(80)
def mark_notifications_read():
    try:
        repos = _get_repos()
        user = _find_basic_user(repos, get_jwt_identity())
        if not user:
            return jsonify({"message": "Usuario no encontrado."}), 404

        data = get_json_body()
        notification_id = get_string_field(data, "notification_id", required=False, max_length=120)
        repos.notifications.mark_read(user["_id"], notification_id or None)
        return jsonify({"message": "Notificaciones actualizadas."}), 200

    except ValidationError:
        raise
    except Exception:
        logger.exception("Error al marcar notificaciones")
        return internal_error("Error al marcar notificaciones.")
