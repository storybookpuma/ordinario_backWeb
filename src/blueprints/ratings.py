from flask import Blueprint, jsonify, request, current_app
from flask_jwt_extended import jwt_required, get_jwt_identity
from marshmallow import ValidationError
import logging

from ..utils.api import get_json_body, get_string_field, rate_limit, internal_error
from ..utils.cache import invalidate_user_home_caches, invalidate_user_profile_caches
from ..utils.jobs import create_queue, enqueue_job

logger = logging.getLogger(__name__)
bp = Blueprint("ratings", __name__)


def _get_repos():
    return current_app.extensions["repositories"]


def _find_basic_user(repos, email):
    finder = getattr(repos.users, "find_basic_by_email", repos.users.find_by_email)
    return finder(email)


def _invalidate_rating_cache(entity_type, entity_id, user_id=None):
    cache = current_app.extensions.get("cache")
    if cache:
        cache.delete(f"details:{entity_type}:{entity_id}")
        if user_id:
            cache.delete(f"entity_state:{user_id}:{entity_type}:{entity_id}")
        cache.delete_prefix(f"mobile:entity_public:")
        cache.delete(f"charts:top_rated:{entity_type}:10")
        cache.delete(f"charts:top_rated:{entity_type}:20")
        cache.delete(f"charts:top_rated:{entity_type}:50")
        cache.delete_prefix("activity:")
        invalidate_user_home_caches(cache, user_id)


def _invalidate_profile_caches(user_id):
    cache = current_app.extensions.get("cache")
    if cache:
        cache.delete_prefix(f"taste_wall:{user_id}:")
        invalidate_user_home_caches(cache, user_id)
        invalidate_user_profile_caches(cache, user_id)


def _record_rating_signal(repos, user_id, entity_type, entity_id, rating, name=None, image=None, artist=None, action="rate"):
    try:
        repos.music_signals.create(
            user_id,
            "songbox",
            "rating",
            entity_type,
            entity_id=entity_id,
            spotify_id=entity_id,
            strength=max(0, min(1, (rating or 0) / 10)),
            metadata={"rating": rating, "name": name, "image": image, "artist": artist, "action": action},
        )
    except Exception:
        logger.exception("Failed to record rating music signal")


def _enqueue_taste_profile_recompute(user):
    queue = create_queue(current_app.config.get("REDIS_URL"), name="spotify")
    user_id = str(user.get("_id") or user.get("id"))
    user_email = user.get("email")
    if not queue or not user_email:
        current_app.logger.debug("Taste profile recompute skipped; queue or user email unavailable")
        return None
    try:
        return enqueue_job(
            queue,
            "src.jobs.taste_profile.recompute_taste_profile_job",
            user_email,
            job_id=f"taste-profile:{user_id}",
            ttl=900,
            result_ttl=900,
            failure_ttl=86400,
            retry_intervals=[60, 180, 600],
        )
    except Exception:
        current_app.logger.debug("Taste profile recompute enqueue failed for %s", user_id, exc_info=True)
        return None


def _validate_rating_payload(data):
    entity_type = get_string_field(data, "entityType", max_length=20)
    entity_id = get_string_field(data, "entityId", max_length=120)
    rating = data.get("rating")

    if entity_type not in ("song", "album", "artist"):
        raise ValidationError({"entityType": ["Tipo de entidad inválido."]})

    if not isinstance(rating, int) or not (1 <= rating <= 10):
        raise ValidationError({"rating": ["La calificación debe ser un número entre 1 y 10."]})

    name = get_string_field(data, "name", required=False, max_length=200)
    image = get_string_field(data, "image", required=False, max_length=1000)
    artist = get_string_field(data, "artist", required=False, max_length=200)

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
        user_email = get_jwt_identity()
        user = _find_basic_user(repos, user_email)
        if not user:
            logger.warning("User not found while rating entity")
            return jsonify({"message": "Usuario no encontrado."}), 404

        user_id = user["_id"]
        existing = repos.ratings.find_user_rating(entity_type, entity_id, user_id)
        if existing:
            logger.info("User already rated entity")
            return jsonify({"message": "Ya has calificado esta entidad."}), 400

        repos.ratings.create(entity_type, entity_id, user_id, rating, name=name, image=image, artist=artist)
        _record_rating_signal(repos, user_id, entity_type, entity_id, rating, name=name, image=image, artist=artist, action="create")
        summary = repos.ratings.summarize_entity(entity_type, entity_id)
        _invalidate_rating_cache(entity_type, entity_id, user_id)
        _invalidate_profile_caches(user_id)
        _enqueue_taste_profile_recompute(user)
        logger.info("Rating summary recalculated")
        return jsonify({
            "message": "Calificación añadida correctamente.",
            "averageRating": summary["averageRating"],
            "ratingCount": summary["ratingCount"],
            "ratingDistribution": summary["ratingDistribution"],
        }), 201

    except ValidationError:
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
        user_email = get_jwt_identity()
        user = _find_basic_user(repos, user_email)
        if not user:
            return jsonify({"message": "Usuario no encontrado."}), 404

        user_id = user["_id"]
        existing = repos.ratings.find_user_rating(entity_type, entity_id, user_id)
        if not existing:
            return jsonify({"message": "Aún no has calificado esta entidad."}), 404

        repos.ratings.update_rating(entity_type, entity_id, user_id, rating, name=name, image=image, artist=artist)
        _record_rating_signal(repos, user_id, entity_type, entity_id, rating, name=name, image=image, artist=artist, action="update")
        summary = repos.ratings.summarize_entity(entity_type, entity_id)
        _invalidate_rating_cache(entity_type, entity_id, user_id)
        _invalidate_profile_caches(user_id)
        _enqueue_taste_profile_recompute(user)
        return jsonify({
            "message": "Calificación actualizada correctamente.",
            "averageRating": summary["averageRating"],
            "ratingCount": summary["ratingCount"],
            "ratingDistribution": summary["ratingDistribution"],
        }), 200

    except ValidationError:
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
            return jsonify({"message": "Tipo de entidad inválido."}), 400

        repos = _get_repos()
        user_email = get_jwt_identity()
        user = _find_basic_user(repos, user_email)
        if not user:
            return jsonify({"message": "Usuario no encontrado."}), 404

        user_id = user["_id"]
        existing = repos.ratings.find_user_rating(entity_type, entity_id, user_id)
        if not existing:
            return jsonify({"message": "Aún no has calificado esta entidad."}), 404

        repos.ratings.delete_rating(entity_type, entity_id, user_id)
        _record_rating_signal(repos, user_id, entity_type, entity_id, 0, action="delete")
        summary = repos.ratings.summarize_entity(entity_type, entity_id)
        _invalidate_rating_cache(entity_type, entity_id, user_id)
        _invalidate_profile_caches(user_id)
        _enqueue_taste_profile_recompute(user)
        return jsonify({
            "message": "Calificación eliminada correctamente.",
            "averageRating": summary["averageRating"],
            "ratingCount": summary["ratingCount"],
            "ratingDistribution": summary["ratingDistribution"],
        }), 200

    except ValidationError:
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
        return jsonify({"message": "Todos los parámetros son obligatorios."}), 400

    if entity_type not in ("song", "album", "artist"):
        logger.warning("Invalid entityType in get_user_rating request")
        return jsonify({"message": "Tipo de entidad inválido."}), 400

    repos = _get_repos()
    user_email = get_jwt_identity()
    user = _find_basic_user(repos, user_email)
    if not user:
        logger.warning("User not found in get_user_rating request")
        return jsonify({"message": "Usuario no encontrado."}), 404

    user_id = user["_id"]
    existing = repos.ratings.find_user_rating(entity_type, entity_id, user_id)
    if existing:
        logger.info("User rating found")
        return jsonify({"rating": existing["rating"]}), 200
    else:
        logger.info("No se encontró calificación existente.")
        return jsonify({"rating": 0}), 200
