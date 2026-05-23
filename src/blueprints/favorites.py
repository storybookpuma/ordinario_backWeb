from flask import Blueprint, jsonify, current_app
from flask_jwt_extended import jwt_required, get_jwt_identity
from marshmallow import ValidationError
import logging

from ..utils.api import get_json_body, get_string_field, validate_entity_type, rate_limit, internal_error
from ..utils.cache import invalidate_user_home_caches, invalidate_user_profile_caches
from ..utils.jobs import create_queue, enqueue_job

logger = logging.getLogger(__name__)
bp = Blueprint("favorites", __name__)


def _get_repos():
    return current_app.extensions["repositories"]


def _find_basic_user(repos, email):
    finder = getattr(repos.users, "find_basic_by_email", repos.users.find_by_email)
    return finder(email)


def _favorites_cache_key(user_id):
    return f"favorites:{user_id}"


def _invalidate_profile_caches(user_id):
    cache = current_app.extensions.get("cache")
    if not cache:
        return
    cache.delete(_favorites_cache_key(user_id))
    cache.delete_prefix(f"taste_wall:{user_id}:")
    invalidate_user_home_caches(cache, user_id)
    invalidate_user_profile_caches(cache, user_id)
    cache.delete_prefix(f"entity_state:{user_id}:")
    cache.delete_prefix("activity:")
    cache.delete(f"profile_details:{user_id}")


def _enqueue_taste_profile_recompute(user):
    queue = create_queue(current_app.config.get("REDIS_URL"), name="spotify")
    user_id = str(user.get("_id") or user.get("id"))
    user_email = user.get("email")
    if not queue or not user_email:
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
        logger.debug("Taste profile recompute enqueue failed for favorite change", exc_info=True)
        return None


def _record_favorite_signal(repos, user_id, favorite):
    try:
        repos.music_signals.create(
            user_id,
            "songbox",
            "favorite",
            favorite["entityType"],
            entity_id=favorite["entityId"],
            spotify_id=favorite["entityId"],
            strength=0.85,
            metadata={
                "name": favorite.get("name"),
                "image": favorite.get("image"),
                "artist": favorite.get("artist"),
            },
        )
    except Exception:
        logger.exception("Failed to record favorite music signal")


@bp.route("/add_favorite", methods=["POST"])
@jwt_required()
@rate_limit(80)
def add_favorite():
    try:
        data = get_json_body()
        entity_type = get_string_field(data, "entityType", max_length=20)
        validate_entity_type(entity_type)
        entity_id = get_string_field(data, "entityId", max_length=120)
        name = get_string_field(data, "name", required=False, max_length=200)
        image = get_string_field(data, "image", required=False, max_length=1000)
        artist = get_string_field(data, "artist", required=False, max_length=200)

        repos = _get_repos()
        current_user_email = get_jwt_identity()
        user = _find_basic_user(repos, current_user_email)
        if not user:
            return jsonify({"message": "Usuario no encontrado."}), 404

        if repos.favorites.exists(user, entity_id):
            return jsonify({"message": "El favorito ya existe."}), 400

        new_favorite = {
            "entityType": entity_type,
            "entityId": entity_id,
            "name": name,
            "image": image,
            "artist": artist,
        }
        repos.favorites.add_for_email(current_user_email, new_favorite)
        _record_favorite_signal(repos, user["_id"], new_favorite)
        _invalidate_profile_caches(user["_id"])
        _enqueue_taste_profile_recompute(user)
        return jsonify({"message": "Favorito agregado exitosamente."}), 200

    except ValidationError:
        raise
    except Exception:
        logger.exception("Error al agregar favorito")
        return internal_error("Error al agregar favorito.")


@bp.route("/remove_favorite", methods=["POST"])
@jwt_required()
@rate_limit(80)
def remove_favorite():
    try:
        data = get_json_body()
        entity_id = get_string_field(data, "entityId", max_length=120)

        repos = _get_repos()
        current_user_email = get_jwt_identity()
        user = _find_basic_user(repos, current_user_email)
        repos.favorites.remove_for_email(current_user_email, entity_id)
        if user:
            _invalidate_profile_caches(user["_id"])
            _enqueue_taste_profile_recompute(user)
        return jsonify({"message": "Favorito eliminado exitosamente."}), 200

    except ValidationError:
        raise
    except Exception:
        logger.exception("Error al eliminar favorito")
        return internal_error("Error al eliminar favorito.")


@bp.route("/get_favorites", methods=["GET"])
@jwt_required()
def get_favorites():
    repos = _get_repos()
    current_user_email = get_jwt_identity()
    user = _find_basic_user(repos, current_user_email)
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404

    cache = current_app.extensions.get("cache")
    cache_key = _favorites_cache_key(user["_id"])
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        return jsonify({"favorites": cached}), 200

    favorites = repos.favorites.list_for_user(user)
    if cache:
        cache.set(cache_key, favorites, ttl=120)
    return jsonify({"favorites": favorites}), 200
