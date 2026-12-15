import logging
from uuid import UUID

from flask import Blueprint, current_app, jsonify, request
from flask_jwt_extended import get_jwt_identity, jwt_required
from marshmallow import ValidationError
from requests import HTTPError

from ..serializers import serialize_public_profile
from ..utils.api import get_int_arg, get_json_body, get_string_field, internal_error, rate_limit
from ..utils.cache import (
    invalidate_groups,
    invalidate_user_home_caches,
    invalidate_user_profile_caches,
    invalidate_user_session_caches,
)

logger = logging.getLogger(__name__)
bp = Blueprint("social", __name__)


def _get_repos():
    return current_app.extensions["repositories"]


def _invalidate_social_caches(email, user_id, target_id=None):
    cache = current_app.extensions.get("cache")
    if not cache:
        return
    invalidate_user_session_caches(cache, email=email, user_id=user_id)
    invalidate_groups(cache, "activity:")
    invalidate_user_home_caches(cache, user_id)
    invalidate_user_profile_caches(cache, user_id)
    cache.delete(f"profile_details:{user_id}")
    if target_id:
        invalidate_user_session_caches(cache, user_id=target_id)
        invalidate_user_home_caches(cache, target_id)
        invalidate_user_profile_caches(cache, target_id)
        cache.delete(f"profile_details:{target_id}")


@bp.route("/follow_user", methods=["POST"])
@jwt_required()
@rate_limit(60)
def follow_user():
    try:
        repos = _get_repos()
        current_user = repos.users.find_basic_by_identity(get_jwt_identity())
        if not current_user:
            return jsonify({"message": "Usuario no encontrado"}), 404

        data = get_json_body()
        profile_id = get_string_field(data, "profile_id", max_length=120)

        target_user = repos.users.find_by_id(profile_id)
        if not target_user:
            return jsonify({"message": "Perfil no encontrado"}), 404

        current_user_id = current_user["_id"]
        if str(current_user_id) == str(target_user["_id"]):
            return jsonify({"message": "No puedes seguir tu propio perfil."}), 400

        repos.users.add_to_set_by_id(target_user["_id"], "followers", str(current_user_id))

        repos.notifications.create(
            target_user["_id"],
            current_user_id,
            "follow",
            entity_type="profile",
            entity_id=current_user_id,
        )
        _invalidate_social_caches(current_user.get("email"), current_user_id, target_user["_id"])

        return jsonify({"message": "Usuario seguido exitosamente"}), 200

    except HTTPError as exc:
        if exc.response is not None and exc.response.status_code == 403 and exc.response.json().get("code") == "PT403":
            return jsonify({"message": "No se puede seguir este perfil."}), 403
        raise
    except ValidationError:
        raise
    except Exception:
        logger.exception("Error al seguir usuario")
        return internal_error("Error al seguir usuario.")


@bp.route("/unfollow_user", methods=["POST"])
@jwt_required()
@rate_limit(60)
def unfollow_user():
    try:
        repos = _get_repos()
        current_user = repos.users.find_basic_by_identity(get_jwt_identity())
        if not current_user:
            return jsonify({"message": "Usuario no encontrado"}), 404

        data = get_json_body()
        profile_id = get_string_field(data, "profile_id", max_length=120)

        target_user = repos.users.find_by_id(profile_id)
        if not target_user:
            return jsonify({"message": "Perfil no encontrado"}), 404

        current_user_id = current_user["_id"]
        repos.users.pull_by_id(target_user["_id"], "followers", str(current_user_id))
        repos.users.pull_by_id(current_user_id, "following", str(target_user["_id"]))
        _invalidate_social_caches(current_user.get("email"), current_user_id, target_user["_id"])

        return jsonify({"message": "Usuario dejado de seguir exitosamente"}), 200

    except ValidationError:
        raise
    except Exception:
        logger.exception("Error al dejar de seguir usuario")
        return internal_error("Error al dejar de seguir usuario.")


@bp.route("/block_user", methods=["POST"])
@jwt_required()
@rate_limit(30)
def block_user():
    try:
        repos = _get_repos()
        current_user = repos.users.find_basic_by_identity(get_jwt_identity())
        if not current_user:
            return jsonify({"message": "Usuario no encontrado"}), 404

        data = get_json_body()
        profile_id = get_string_field(data, "profile_id", max_length=120)
        target_user = repos.users.find_by_id(profile_id)
        if not target_user:
            return jsonify({"message": "Perfil no encontrado"}), 404

        current_user_id = current_user["_id"]
        target_user_id = target_user["_id"]
        if str(current_user_id) == str(target_user_id):
            return jsonify({"message": "No puedes bloquear tu propio perfil."}), 400

        repos.users.block_user(current_user_id, target_user_id)
        _invalidate_social_caches(current_user.get("email"), current_user_id, target_user_id)
        return jsonify({"message": "Usuario bloqueado."}), 200

    except ValidationError:
        raise
    except Exception:
        logger.exception("Error al bloquear usuario")
        return internal_error("Error al bloquear usuario.")


@bp.route("/unblock_user", methods=["POST"])
@jwt_required()
@rate_limit(30)
def unblock_user():
    try:
        repos = _get_repos()
        current_user = repos.users.find_basic_by_identity(get_jwt_identity())
        if not current_user:
            return jsonify({"message": "Usuario no encontrado"}), 404

        data = get_json_body()
        profile_id = get_string_field(data, "profile_id", max_length=120)
        repos.users.unblock_user(current_user["_id"], profile_id)
        _invalidate_social_caches(current_user.get("email"), current_user["_id"], profile_id)
        return jsonify({"message": "Usuario desbloqueado."}), 200

    except ValidationError:
        raise
    except Exception:
        logger.exception("Error al desbloquear usuario")
        return internal_error("Error al desbloquear usuario.")


@bp.route("/get_following_details", methods=["POST"])
@jwt_required()
def get_following_details():
    repos = _get_repos()
    current_user = repos.users.find_basic_by_identity(get_jwt_identity())
    if not current_user:
        return jsonify({"message": "Usuario no encontrado"}), 404

    data = get_json_body()
    ids = data.get("ids", [])
    if not isinstance(ids, list):
        return jsonify({"message": "El campo 'ids' debe ser una lista."}), 400

    ids = [str(item) for item in ids[:100] if item]
    found_users = repos.users.find_many_by_ids(ids)
    users_list = [serialize_public_profile(u) for u in found_users]

    return jsonify({"users": users_list}), 200

@bp.get("/blocked_users")
@jwt_required()
@rate_limit(90)
def blocked_users():
    repos = _get_repos()
    actor = repos.users.find_basic_by_identity(get_jwt_identity())
    if not actor:
        return jsonify({"message": "Sesión no disponible."}), 401
    limit = get_int_arg("limit", 30, minimum=1, maximum=50)
    after = request.args.get("after")
    try:
        after = str(UUID(after)) if after else None
    except ValueError:
        return jsonify({"message": "Cursor inválido."}), 400
    rows = repos.users.blocked_page(actor["_id"], after, limit + 1)
    response = jsonify(users=rows[:limit], nextCursor=rows[limit-1]["id"] if len(rows)>limit else None)
    response.headers["Cache-Control"] = "private, no-store"
    return response
