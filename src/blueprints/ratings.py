import logging

from flask import Blueprint, current_app, jsonify, request
from flask_jwt_extended import get_jwt_identity, jwt_required
from marshmallow import ValidationError
from redis.exceptions import RedisError

from ..services.artist_highlights import credit_cached_vote
from ..services.rating_effects import refresh_rating_views
from ..spotify_integration import spotify_personal_features_enabled
from ..utils.api import get_json_body, get_string_field, internal_error, json_error, rate_limit

logger = logging.getLogger(__name__)
bp = Blueprint("ratings", __name__)


def _get_repos():
    return current_app.extensions["repositories"]


def _rating_response(repos, user, entity_type, entity_id, rating, *, action, message, status, **metadata):
    if rating:
        credit_cached_vote(repos, current_app.extensions.get("cache"), entity_type, entity_id)
    summary = refresh_rating_views(
        repos, current_app.extensions.get("cache"), current_app.config.get("REDIS_URL"),
        user, entity_type, entity_id, rating, action=action, **metadata,
    )
    return jsonify({"message": message, **summary}), status


def _validate_rating_payload(data):
    entity_type = get_string_field(data, "entityType", max_length=20)
    entity_id = get_string_field(data, "entityId", max_length=120)
    rating = data.get("rating")

    if entity_type not in ("song", "album", "artist"):
        raise ValidationError({"entityType": ["Tipo de entidad inválido."]})

    if type(rating) is not int or not (1 <= rating <= 10):
        raise ValidationError({"rating": ["La calificación debe ser un número entre 1 y 10."]})

    name = get_string_field(data, "name", required=False, max_length=200)
    image = get_string_field(data, "image", required=False, max_length=1000)
    artist = get_string_field(data, "artist", required=False, max_length=200)

    if not spotify_personal_features_enabled():
        name = image = artist = None

    return entity_type, entity_id, rating, name, image, artist


@bp.route("/rate_entity", methods=["POST"])
@jwt_required()
@rate_limit(60)
def rate_entity():
    try:
        data = get_json_body()
        entity_type, entity_id, rating, name, image, artist = _validate_rating_payload(data)

        logger.info("rate_entity request received")

        repos = _get_repos()
        user = repos.users.find_basic_by_identity(get_jwt_identity())
        if not user:
            logger.warning("User not found while rating entity")
            return json_error("Usuario no encontrado.", 404, code="user_not_found")

        user_id = user["_id"]
        existing = repos.ratings.find_user_rating(entity_type, entity_id, user_id)
        if existing:
            logger.info("User already rated entity")
            return json_error("Ya has calificado esta entidad.", 400, code="rating_exists")

        repos.ratings.create(entity_type, entity_id, user_id, rating, name=name, image=image, artist=artist)
        return _rating_response(
            repos, user, entity_type, entity_id, rating, action="create",
            message="Calificación añadida correctamente.", status=201, name=name, image=image, artist=artist,
        )

    except (ValidationError, RedisError):
        raise
    except Exception:
        logger.exception("Error al añadir calificación")
        return internal_error("Error al añadir calificación.")


@bp.route("/rate_entity", methods=["PUT"])
@jwt_required()
@rate_limit(60)
def update_rate_entity():
    try:
        data = get_json_body()
        entity_type, entity_id, rating, name, image, artist = _validate_rating_payload(data)

        repos = _get_repos()
        user = repos.users.find_basic_by_identity(get_jwt_identity())
        if not user:
            return json_error("Usuario no encontrado.", 404, code="user_not_found")

        user_id = user["_id"]
        existing = repos.ratings.find_user_rating(entity_type, entity_id, user_id)
        if not existing:
            return json_error("Aún no has calificado esta entidad.", 404, code="rating_not_found")

        repos.ratings.update_rating(entity_type, entity_id, user_id, rating, name=name, image=image, artist=artist)
        return _rating_response(
            repos, user, entity_type, entity_id, rating, action="update",
            message="Calificación actualizada correctamente.", status=200, name=name, image=image, artist=artist,
        )

    except (ValidationError, RedisError):
        raise
    except Exception:
        logger.exception("Error al actualizar calificación")
        return internal_error("Error al actualizar calificación.")


@bp.route("/rate_entity", methods=["DELETE"])
@jwt_required()
@rate_limit(60)
def delete_rate_entity():
    try:
        data = get_json_body()
        entity_type = get_string_field(data, "entityType", max_length=20)
        entity_id = get_string_field(data, "entityId", max_length=120)

        if entity_type not in ("song", "album", "artist"):
            return json_error("Tipo de entidad inválido.", 400, code="validation_error")

        repos = _get_repos()
        user = repos.users.find_basic_by_identity(get_jwt_identity())
        if not user:
            return json_error("Usuario no encontrado.", 404, code="user_not_found")

        user_id = user["_id"]
        existing = repos.ratings.find_user_rating(entity_type, entity_id, user_id)
        if not existing:
            return json_error("Aún no has calificado esta entidad.", 404, code="rating_not_found")

        repos.ratings.delete_rating(entity_type, entity_id, user_id)
        return _rating_response(
            repos, user, entity_type, entity_id, 0, action="delete",
            message="Calificación eliminada correctamente.", status=200,
        )

    except (ValidationError, RedisError):
        raise
    except Exception:
        logger.exception("Error al eliminar calificación")
        return internal_error("Error al eliminar calificación.")


@bp.route("/get_user_rating", methods=["GET"])
@jwt_required()
def get_user_rating():
    entity_type = request.args.get("entityType", "").strip()
    entity_id = request.args.get("entityId", "").strip()

    logger.info("get_user_rating request received")

    if not entity_type or not entity_id:
        logger.warning("Missing parameters in get_user_rating request.")
        return json_error("Todos los parámetros son obligatorios.", 400, code="validation_error")

    if entity_type not in ("song", "album", "artist"):
        logger.warning("Invalid entityType in get_user_rating request")
        return json_error("Tipo de entidad inválido.", 400, code="validation_error")

    repos = _get_repos()
    user = repos.users.find_basic_by_identity(get_jwt_identity())
    if not user:
        logger.warning("User not found in get_user_rating request")
        return json_error("Usuario no encontrado.", 404, code="user_not_found")

    user_id = user["_id"]
    existing = repos.ratings.find_user_rating(entity_type, entity_id, user_id)
    if existing:
        logger.info("User rating found")
        return jsonify({"rating": existing["rating"]}), 200
    else:
        logger.info("No se encontró calificación existente.")
        return jsonify({"rating": 0}), 200
