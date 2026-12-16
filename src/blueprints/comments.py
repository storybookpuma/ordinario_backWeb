import hashlib
import logging
from datetime import datetime, timezone

from flask import Blueprint, current_app, jsonify, request
from flask_jwt_extended import get_jwt_identity, jwt_required
from marshmallow import ValidationError
from requests import RequestException

from ..serializers import serialize_public_comment
from ..services.posting import check_text, posting_failure
from ..spotify_integration import spotify_personal_features_enabled
from ..utils.api import (
    get_int_arg,
    get_json_body,
    get_string_field,
    internal_error,
    json_error,
    rate_limit,
    validate_entity_type,
)
from ..utils.cache import (
    invalidate_after_write,
    invalidate_groups,
    invalidate_mobile_entity_public_cache,
    invalidate_user_home_caches,
    scoped_key,
)
from ..utils.perf import elapsed_ms, log_perf, now_ms
from ..utils.session import profile_hidden
from ..utils.timestamp_cursor import encode_timestamp_cursor, parse_timestamp_cursor
from .community_rules import has_accepted_rules, rules_required

logger = logging.getLogger(__name__)

bp = Blueprint("comments", __name__, url_prefix="/<entity_type>/<entity_id>")
REVIEW_ENTITY_TYPES = {"song", "album", "artist"}
REVIEW_TITLE_LIMIT = 80


def _get_repos():
    return current_app.extensions["repositories"]


def _find_basic_user(repos, identity):
    finder = getattr(repos.users, "find_basic_by_identity", None) or getattr(repos.users, "find_basic_by_email", None) or repos.users.find_by_email
    return finder(identity)


def _resolve_entity_read(entity_type, entity_id):
    repos = _get_repos()
    if entity_type == "profile":
        entity_obj_id = repos.users.get_profile_entity_id(entity_id)
        if not entity_obj_id or profile_hidden(repos, entity_obj_id):
            return None
        return entity_obj_id
    return entity_id


def _get_author_ratings(repos, entity_type, entity_id, page):
    if entity_type == "profile" or not page:
        return {}
    authors = {str(item["user_id"]) for item in page}
    return repos.ratings.for_authors(entity_type, entity_id, authors)


def _invalidate_comment_side_effect_caches(user_id):
    cache = current_app.extensions.get("cache")
    if not cache:
        return
    invalidate_groups(cache, "activity:", f"taste_wall:{user_id}:")
    invalidate_user_home_caches(cache, user_id)


def _blocked_cache_key(blocked_user_ids):
    return hashlib.sha256(",".join(sorted(map(str, blocked_user_ids))).encode()).hexdigest() if blocked_user_ids else "none"


def _comments_cache_prefix(entity_type, entity_id):
    return f"comments:{entity_type}:{entity_id}:"


def _invalidate_comments_cache(entity_type, entity_id):
    cache = current_app.extensions.get("cache")
    if cache:
        invalidate_groups(cache, _comments_cache_prefix(entity_type, entity_id))


def _invalidate_comment_count_cache(entity_type, entity_id):
    cache = current_app.extensions.get("cache")
    if cache and entity_type != "profile":
        invalidate_mobile_entity_public_cache(cache, entity_type, entity_id)
        invalidate_groups(cache, f"charts:top_rated:v2:{entity_type}:")


def _root_notification_id(repos, comment, entity_type, entity_id):
    """Resolve only a provable root; old nested replies are not always direct."""
    if not comment:
        return None
    parent_id = comment.get("parent_id")
    if not parent_id:
        return str(comment["_id"])
    try:
        parent = repos.comments.find_for_entity(parent_id, entity_type, entity_id, root_only=True)
    except RequestException:
        logger.warning("Could not resolve comment root for notification", exc_info=True)
        return None
    return str(parent["_id"]) if parent else None


def _notify_comment_interaction(repos, owner_id, actor_id, interaction, *, entity_type, entity_id, metadata):
    try:
        repos.notifications.create(
            owner_id, actor_id, interaction, entity_type=entity_type, entity_id=entity_id, metadata=metadata,
        )
    except RequestException:
        logger.warning("Comment saved; notification could not be delivered", exc_info=True)


@bp.route("/comments", methods=["POST"])
@jwt_required()
@rate_limit(30)
def add_comment(entity_type, entity_id):
    try:
        validate_entity_type(entity_type)
        repos = _get_repos()

        current_user_email = get_jwt_identity()
        user = _find_basic_user(repos, current_user_email)
        if not user:
            return jsonify({"message": "Usuario no encontrado."}), 404

        user_id = str(user["_id"])
        username = user["username"]
        user_photo = user.get("profile_picture", "")

        data = get_json_body()
        comment_text = get_string_field(data, "comment_text", max_length=500)
        name = get_string_field(data, "name", required=False, max_length=200)
        image = get_string_field(data, "image", required=False, max_length=1000)
        artist = get_string_field(data, "artist", required=False, max_length=200)
        parent_id = get_string_field(data, "parent_id", required=False, max_length=120)
        if entity_type in REVIEW_ENTITY_TYPES and not spotify_personal_features_enabled():
            name = image = artist = None
        is_review = entity_type in REVIEW_ENTITY_TYPES and not parent_id
        review_title = get_string_field(data, "review_title", required=is_review, max_length=REVIEW_TITLE_LIMIT)
        if review_title and not is_review:
            return json_error("Solo las reseñas pueden tener título.", 400)
        if not has_accepted_rules(user):
            return rules_required()
        rejection = check_text(review_title, comment_text)
        if rejection:
            return rejection

        entity_obj_id = _resolve_entity_read(entity_type, entity_id)
        if entity_obj_id is None:
            return jsonify({"message": "ID de entidad inválido."}), 400

        comment = {
            "entity_type": entity_type,
            "entity_id": entity_obj_id,
            "user_id": user_id,
            "username": username,
            "user_photo": user_photo,
            "comment_text": comment_text,
            "name": name,
            "image": image,
            "artist": artist,
            "timestamp": datetime.now(timezone.utc),
            "likes": 0,
            "liked_by": [],
        }
        if parent_id:
            comment["parent_id"] = parent_id
        if review_title:
            comment["review_title"] = review_title

        rating = repos.ratings.find_user_rating(entity_type, entity_id, user["_id"])
        parent_comment = repos.comments.find_for_entity(parent_id, entity_type, entity_obj_id, include_parent=True) if parent_id else None
        inserted = repos.comments.create(comment)
        inserted = serialize_public_comment(inserted, entity_type)
        inserted["author_rating"] = rating["rating"] if rating else 0
        inserted["reply_count"] = 0
        if parent_comment:
            metadata = {"commentId": inserted.get("_id"), "parentCommentId": parent_id}
            root_id = _root_notification_id(repos, parent_comment, entity_type, entity_obj_id)
            if root_id:
                metadata["rootCommentId"] = root_id
            _notify_comment_interaction(
                repos, parent_comment.get("user_id"), user_id, "reply",
                entity_type=entity_type, entity_id=entity_id, metadata=metadata,
            )

        invalidate_after_write(
            "comment creation",
            lambda: _invalidate_comments_cache(entity_type, entity_obj_id),
            lambda: _invalidate_comment_count_cache(entity_type, entity_obj_id),
            lambda: _invalidate_comment_side_effect_caches(user_id),
        )
        return jsonify({"message": "Comentario agregado exitosamente.", "comment": inserted}), 201

    except ValidationError:
        raise
    except Exception as error:
        rejection = posting_failure(error)
        if rejection:
            return rejection
        logger.exception("Error al agregar comentario")
        return internal_error("Error al agregar el comentario.")


@bp.patch("/comments/<uuid:comment_id>")
@jwt_required()
@rate_limit(60)
def update_review_title(entity_type, entity_id, comment_id):
    if entity_type not in REVIEW_ENTITY_TYPES:
        return json_error("Solo las reseñas pueden tener título.", 400)

    data = get_json_body()
    title = get_string_field(data, "review_title", max_length=REVIEW_TITLE_LIMIT)

    repos = _get_repos()
    user = _find_basic_user(repos, get_jwt_identity())
    if not user:
        return json_error("Usuario no encontrado.", 404)

    if not has_accepted_rules(user):
        return rules_required()
    rejection = check_text(title)
    if rejection:
        return rejection
    try:
        if not repos.comments.set_review_title(comment_id, entity_type, entity_id, user["_id"], title):
            return json_error("Esta reseña no está disponible.", 404)
    except RequestException as error:
        rejection = posting_failure(error)
        if rejection:
            return rejection
        logger.exception("Error al actualizar el título de una reseña")
        return internal_error("No se pudo guardar el título.")

    invalidate_after_write("review title update", lambda: _invalidate_comments_cache(entity_type, entity_id))
    return jsonify({"review_title": title}), 200


@bp.route("/comments/<comment_id>", methods=["DELETE"])
@jwt_required()
@rate_limit(60)
def delete_comment(entity_type, entity_id, comment_id):
    try:
        validate_entity_type(entity_type)
        repos = _get_repos()

        current_user_email = get_jwt_identity()
        user = _find_basic_user(repos, current_user_email)
        if not user:
            return jsonify({"message": "Usuario no encontrado."}), 404

        user_id = str(user["_id"])

        entity_obj_id = _resolve_entity_read(entity_type, entity_id)
        if entity_obj_id is None:
            return jsonify({"message": "ID de entidad inválido."}), 400

        comment = repos.comments.find_for_entity(comment_id, entity_type, entity_obj_id)
        if not comment:
            return jsonify({"message": "Comentario no encontrado."}), 404
        if comment["user_id"] != user_id:
            return jsonify({"message": "No tienes permiso para eliminar este comentario."}), 403

        repos.comments.delete_by_id(comment_id)
        invalidate_after_write(
            "comment deletion",
            lambda: _invalidate_comments_cache(entity_type, entity_obj_id),
            lambda: _invalidate_comment_count_cache(entity_type, entity_obj_id),
            lambda: _invalidate_comment_side_effect_caches(user_id),
        )
        return jsonify({"message": "Comentario eliminado exitosamente."}), 200

    except ValidationError:
        raise
    except Exception:
        logger.exception("Error al eliminar comentario")
        return internal_error("Error al eliminar el comentario.")


@bp.route("/comments", methods=["GET"])
@jwt_required()
@rate_limit(120)
def get_comments(entity_type, entity_id):
    started = now_ms()
    try:
        current_app.logger.debug("Comment list request received")
        validate_entity_type(entity_type)
        repos = _get_repos()
        current_user_email = get_jwt_identity()
        current_user = _find_basic_user(repos, current_user_email)
        if not current_user:
            return jsonify({"message": "Usuario no encontrado."}), 404
        blocked_user_ids = repos.users.blocked_user_ids(current_user["_id"])

        entity_obj_id = _resolve_entity_read(entity_type, entity_id)
        if entity_obj_id is None:
            current_app.logger.warning("Invalid entity ID in comment list request")
            return jsonify({"message": "ID de entidad inválido."}), 400

        page = get_int_arg("page", 1, minimum=1)
        limit = get_int_arg("limit", 10, minimum=1, maximum=100)
        cursor = request.args.get("cursor")
        try:
            parse_timestamp_cursor(cursor)
        except (ValueError, OverflowError):
            return json_error("Cursor inválido.", 400, code="invalid_cursor")
        block_key = _blocked_cache_key(blocked_user_ids)
        skip = (page - 1) * limit
        cache = current_app.extensions.get("cache")
        preview = entity_type == "album" and request.args.get("view") == "weekly"
        if preview:
            limit, page, skip, cursor = 1, 1, 0, None
        variant = "weekly" if preview else "v2"
        cache_key = scoped_key(cache, _comments_cache_prefix(entity_type, entity_obj_id),
                               f"{variant}:user:{current_user['_id']}:blocked:{block_key}:cursor:{cursor or 'first'}:page:{page}:limit:{limit}")
        cached = cache.get(cache_key) if cache else None
        if cached is not None:
            log_perf("comments_list", duration_ms=elapsed_ms(started), cache_hit=True, entity_type=entity_type)
            return jsonify(cached), 200

        if cursor:
            comments_cursor = repos.comments.list_for_entity_cursor(entity_type, entity_obj_id, cursor=cursor, limit=limit + 1, excluded_user_ids=blocked_user_ids)
        else:
            comments_cursor = repos.comments.list_for_entity(entity_type, entity_obj_id, skip, limit + 1, excluded_user_ids=blocked_user_ids)
        if preview:
            summary = repos.ratings.summarize_entity(entity_type, entity_id)
            payload = {
                "comments": [{"_id": str(row["_id"]), "username": row.get("username"),
                              "comment_text": row.get("comment_text")} for row in comments_cursor[:1]],
                "averageRating": summary["averageRating"], "ratingCount": summary["ratingCount"],
            }
            if cache:
                cache.set(cache_key, payload, ttl=60)
            return jsonify(payload), 200

        has_more = len(comments_cursor) > limit
        comments_cursor = comments_cursor[:limit]
        next_cursor = encode_timestamp_cursor(comments_cursor[-1]["timestamp"], comments_cursor[-1]["_id"]) if has_more else None
        comments = []
        for comment in comments_cursor:
            try:
                comments.append(serialize_public_comment(comment, entity_type))
            except Exception:
                current_app.logger.error("Error al procesar un comentario")
                return internal_error("Error al procesar un comentario.")

        author_ratings = _get_author_ratings(repos, entity_type, entity_id, comments)
        for comment in comments:
            uid = str(comment.get("user_id", ""))
            comment["author_rating"] = author_ratings.get(uid, 0)

        reply_counts = repos.comments.reply_counts([c["_id"] for c in comments])
        for comment in comments:
            comment["reply_count"] = reply_counts.get(comment["_id"], 0)

        total_comments = repos.comments.count_for_entity(entity_type, entity_obj_id, excluded_user_ids=blocked_user_ids)
        total_pages = (total_comments + limit - 1) // limit

        current_app.logger.debug("Comments fetched")
        payload = {
            "comments": comments,
            "pagination": {
                "total_comments": total_comments,
                "total_pages": total_pages,
                "page": page,
                "current_page": page,
                "nextCursor": next_cursor,
                "hasMore": has_more,
            },
            "nextCursor": next_cursor,
            "hasMore": has_more,
        }
        if cache:
            cache.set(cache_key, payload, ttl=60)
        log_perf("comments_list", duration_ms=elapsed_ms(started), cache_hit=False, entity_type=entity_type, count=len(comments), has_more=has_more)
        return jsonify(payload), 200

    except ValidationError:
        raise
    except Exception:
        current_app.logger.error("Error al obtener los comentarios")
        return internal_error("Error al obtener los comentarios.")


@bp.route("/comments/<uuid:comment_id>", methods=["GET"])
@jwt_required()
@rate_limit(120)
def get_comment(entity_type, entity_id, comment_id):
    validate_entity_type(entity_type)
    repos = _get_repos()
    user = _find_basic_user(repos, get_jwt_identity())
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404

    entity_obj_id = _resolve_entity_read(entity_type, entity_id)
    if entity_obj_id is None:
        return jsonify({"message": "ID de entidad inválido."}), 400

    try:
        excluded = {str(user_id) for user_id in repos.users.blocked_user_ids(user["_id"])}
        comment = repos.comments.find_for_entity(comment_id, entity_type, entity_obj_id, root_only=True)
        if comment and str(comment["user_id"]) not in excluded:
            rating = repos.ratings.find_user_rating(entity_type, entity_id, comment["user_id"])
            result = serialize_public_comment(comment, entity_type)
            result["author_rating"] = rating["rating"] if rating else 0
            result["reply_count"] = repos.comments.reply_counts([result["_id"]]).get(result["_id"], 0)
            return jsonify({"comment": result}), 200
        return jsonify({"message": "Esta reseña no está disponible."}), 404
    except Exception:
        logger.exception("Error al obtener una reseña")
        return internal_error("No se pudo cargar la reseña.")


@bp.route("/comments/<comment_id>/replies", methods=["GET"])
@jwt_required()
@rate_limit(120)
def get_replies(entity_type, entity_id, comment_id):
    try:
        validate_entity_type(entity_type)
        repos = _get_repos()
        current_user_email = get_jwt_identity()
        current_user = _find_basic_user(repos, current_user_email)
        if not current_user:
            return jsonify({"message": "Usuario no encontrado."}), 404
        blocked_user_ids = repos.users.blocked_user_ids(current_user["_id"])

        entity_obj_id = _resolve_entity_read(entity_type, entity_id)
        if entity_obj_id is None:
            return jsonify({"message": "ID de entidad inválido."}), 400

        cache = current_app.extensions.get("cache")
        limit = get_int_arg("limit", 5, minimum=1, maximum=25)
        cursor = request.args.get("cursor")
        try:
            parse_timestamp_cursor(cursor)
        except (ValueError, OverflowError):
            return json_error("Cursor inválido.", 400, code="invalid_cursor")
        block_key = _blocked_cache_key(blocked_user_ids)
        cache_key = scoped_key(cache, _comments_cache_prefix(entity_type, entity_obj_id),
                               f"v2:replies:{comment_id}:cursor:{cursor or 'first'}:limit:{limit}:user:{current_user['_id']}:blocked:{block_key}")
        cached = cache.get(cache_key) if cache else None
        if cached is not None:
            return jsonify(cached), 200

        replies_cursor = repos.comments.list_replies(comment_id, cursor=cursor, limit=limit + 1, excluded_user_ids=blocked_user_ids)
        has_more = len(replies_cursor) > limit
        replies_cursor = replies_cursor[:limit]
        next_cursor = encode_timestamp_cursor(replies_cursor[-1]["timestamp"], replies_cursor[-1]["_id"]) if has_more else None
        replies = []
        for reply in replies_cursor:
            try:
                replies.append(serialize_public_comment(reply, entity_type))
            except Exception:
                current_app.logger.error("Error al procesar reply")

        author_ratings = _get_author_ratings(repos, entity_type, entity_id, replies)
        for reply in replies:
            uid = str(reply.get("user_id", ""))
            reply["author_rating"] = author_ratings.get(uid, 0)
            reply["reply_count"] = 0

        payload = {
            "replies": replies,
            "nextCursor": next_cursor,
            "hasMore": has_more,
        }
        if cache:
            cache.set(cache_key, payload, ttl=60)
        return jsonify(payload), 200

    except ValidationError:
        raise
    except Exception:
        logger.exception("Error al obtener respuestas")
        return internal_error("Error al obtener respuestas.")


@bp.route("/comments/<comment_id>/report", methods=["POST"])
@jwt_required()
@rate_limit(20)
def report_comment(entity_type, entity_id, comment_id):
    try:
        validate_entity_type(entity_type)
        repos = _get_repos()
        current_user_email = get_jwt_identity()
        user = _find_basic_user(repos, current_user_email)
        if not user:
            return jsonify({"message": "Usuario no encontrado."}), 404

        entity_obj_id = _resolve_entity_read(entity_type, entity_id)
        if entity_obj_id is None:
            return jsonify({"message": "ID de entidad inválido."}), 400

        comment = repos.comments.find_for_entity(comment_id, entity_type, entity_obj_id)
        if not comment:
            return jsonify({"message": "Comentario no encontrado."}), 404
        if str(comment.get("user_id")) == str(user["_id"]):
            return jsonify({"message": "No puedes reportar tu propio comentario."}), 400

        data = get_json_body()
        reason = get_string_field(data or {}, "reason", required=False, max_length=120)
        repos.comments.report(comment_id, user["_id"], reason)
        return jsonify({"message": "Reporte recibido."}), 201

    except ValidationError:
        raise
    except Exception:
        logger.exception("Error al reportar comentario")
        return internal_error("Error al reportar comentario.")


@bp.route("/comments/<comment_id>/like", methods=["POST", "PUT"])
@jwt_required()
@rate_limit(120)
def like_comment(entity_type, entity_id, comment_id):
    try:
        repos = _get_repos()
        current_user_email = get_jwt_identity()
        user = _find_basic_user(repos, current_user_email)
        if not user:
            return jsonify({"message": "Usuario no encontrado."}), 404
        user_id = str(user["_id"])

        validate_entity_type(entity_type)

        entity_obj_id = _resolve_entity_read(entity_type, entity_id)
        if entity_obj_id is None:
            return jsonify({"message": "ID de entidad inválido."}), 400

        comment = repos.comments.find_for_entity(comment_id, entity_type, entity_obj_id, include_parent=True)
        if not comment:
            return jsonify({"message": "Comentario no encontrado."}), 404

        if request.method == "PUT":
            liked = get_json_body().get("liked")
            if not isinstance(liked, bool):
                raise ValidationError({"liked": ["Debe ser true o false."]})
        else:
            liked = user_id not in comment.get("liked_by", [])

        changed = repos.comments.set_like(comment_id, user_id, liked)
        if changed:
            invalidate_after_write("comment reaction", lambda: _invalidate_comments_cache(entity_type, entity_obj_id))
        if changed and liked:
            metadata = {"commentId": comment_id}
            root_id = _root_notification_id(repos, comment, entity_type, entity_obj_id)
            if root_id:
                metadata["rootCommentId"] = root_id
            _notify_comment_interaction(
                repos, comment.get("user_id"), user_id, "comment_like",
                entity_type=entity_type, entity_id=entity_id, metadata=metadata,
            )
        comment = repos.comments.find_for_entity(comment_id, entity_type, entity_obj_id)
        if not comment:
            return jsonify({"message": "Comentario no encontrado."}), 404
        liked = user_id in comment.get("liked_by", [])
        updated = serialize_public_comment(comment, entity_type)
        return jsonify({"message": "Like actualizado.", "comment": updated, "liked": liked}), 200

    except ValidationError:
        raise
    except Exception:
        logger.exception("Error en like_comment")
        return internal_error("Error al procesar el like.")
