from flask import Blueprint, jsonify, current_app
from flask_jwt_extended import jwt_required, get_jwt_identity
from marshmallow import ValidationError
import logging

from ..utils.api import get_json_body, get_string_field, rate_limit, internal_error, json_error
from ..services.monthly_wrapped import wrapped_cache_prefix
from ..spotify_integration import spotify_personal_features_enabled
from ..utils.cache import entity_state_cache_key, invalidate_after_write, invalidate_user_home_caches, invalidate_user_profile_caches
from ..utils.jobs import create_queue, enqueue_job, stable_job_id

logger = logging.getLogger(__name__)
bp = Blueprint("favorites", __name__)
FAVORITE_TYPES = {"album", "artist", "song"}


def _get_repos():
    return current_app.extensions["repositories"]


def _favorites_cache_key(user_id):
    return f"favorites:{user_id}"


def _invalidate_profile_caches(user_id, entity_type, entity_id):
    cache = current_app.extensions.get("cache")
    if not cache:
        return
    cache.delete_prefix(wrapped_cache_prefix(user_id))
    cache.delete(_favorites_cache_key(user_id))
    cache.delete_prefix(f"taste_wall:{user_id}:")
    invalidate_user_home_caches(cache, user_id)
    invalidate_user_profile_caches(cache, user_id)
    cache.delete(entity_state_cache_key(user_id, entity_type, entity_id))
    cache.delete_prefix("activity:")
    cache.delete(f"profile_details:{user_id}")


def _enqueue_taste_profile_recompute(user):
    user_id = str(user.get("_id") or user.get("id"))
    user_email = user.get("email")
    if not user_email:
        return None
    try:
        queue = create_queue(current_app.config.get("REDIS_URL"), name="spotify")
        if not queue:
            return None
        return enqueue_job(
            queue,
            "src.jobs.taste_profile.recompute_taste_profile_job",
            user_email,
            job_id=stable_job_id("taste-profile", user_id),
            ttl=900,
            result_ttl=900,
            failure_ttl=86400,
            retry_intervals=[60, 180, 600],
        )
    except Exception:
        logger.warning("Taste profile recompute enqueue failed for favorite change", exc_info=True)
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


def _favorite_type(data, *, required):
    entity_type = get_string_field(data, "entityType", required=required, max_length=20)
    if entity_type and entity_type not in FAVORITE_TYPES:
        raise ValidationError({"entityType": ["El tipo debe ser album, artist o song."]})
    return entity_type


def _refresh_after_change(user, entity_type, entity_id, changed):
    invalidate_after_write(
        "favorite change",
        lambda: _invalidate_profile_caches(user["_id"], entity_type, entity_id),
    )
    if changed and spotify_personal_features_enabled():
        _enqueue_taste_profile_recompute(user)


@bp.route("/add_favorite", methods=["POST"])
@jwt_required()
@rate_limit(80)
def add_favorite():
    try:
        data = get_json_body()
        entity_type = _favorite_type(data, required=True)
        entity_id = get_string_field(data, "entityId", max_length=120)
        name = get_string_field(data, "name", required=False, max_length=200)
        image = get_string_field(data, "image", required=False, max_length=1000)
        artist = get_string_field(data, "artist", required=False, max_length=200)

        repos = _get_repos()
        user = repos.users.find_basic_by_identity(get_jwt_identity())
        if not user:
            return jsonify({"message": "Usuario no encontrado."}), 404

        if not spotify_personal_features_enabled():
            name = image = artist = None

        new_favorite = {
            "entityType": entity_type,
            "entityId": entity_id,
            "name": name,
            "image": image,
            "artist": artist,
        }
        changed = repos.favorites.add_for_user(user["_id"], new_favorite)
        if changed:
            _record_favorite_signal(repos, user["_id"], new_favorite)
        _refresh_after_change(user, entity_type, entity_id, changed)
        return jsonify({"message": "Favorito guardado.", "isFavorite": True}), 200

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
        entity_type = _favorite_type(data, required=False)

        repos = _get_repos()
        user = repos.users.find_basic_by_identity(get_jwt_identity())
        if not user:
            return jsonify({"message": "Usuario no encontrado."}), 404
        if not entity_type:
            # Older clients omitted the type. Only act when the ID is unambiguous.
            types = repos.favorites.types_for_id(user["_id"], entity_id)
            if len(types) > 1:
                return json_error("Indica el tipo de favorito que quieres quitar.", 409, code="favorite_type_required")
            if not types:
                return jsonify({"message": "Favorito quitado.", "isFavorite": False}), 200
            entity_type = types[0]

        changed = repos.favorites.remove_for_user(user["_id"], entity_type, entity_id)
        _refresh_after_change(user, entity_type, entity_id, changed)
        return jsonify({"message": "Favorito quitado.", "isFavorite": False}), 200

    except ValidationError:
        raise
    except Exception:
        logger.exception("Error al eliminar favorito")
        return internal_error("Error al eliminar favorito.")


@bp.route("/get_favorites", methods=["GET"])
@jwt_required()
def get_favorites():
    repos = _get_repos()
    user = repos.users.find_basic_by_identity(get_jwt_identity())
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
