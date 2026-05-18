from flask import Blueprint, jsonify, current_app
from flask_jwt_extended import jwt_required, get_jwt_identity
from collections import Counter

from ..utils.api import get_int_arg, rate_limit, json_error, internal_error

bp = Blueprint("mobile", __name__)


def _repos():
    return current_app.extensions["repositories"]


def _cache():
    return current_app.extensions.get("cache")


def _session_user(repos):
    email = get_jwt_identity()
    cache = _cache()
    cache_key = f"session_user:{email}"
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        return cached
    finder = getattr(repos.users, "find_session_by_email", repos.users.find_by_email)
    user = finder(email)
    if user and cache:
        cache.set(cache_key, user, ttl=60)
    return user


def _basic_user(repos):
    email = get_jwt_identity()
    cache = _cache()
    cache_key = f"basic_user:{email}"
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        return cached
    finder = getattr(repos.users, "find_basic_by_email", repos.users.find_by_email)
    user = finder(email)
    if user and cache:
        cache.set(cache_key, user, ttl=60)
    return user


def _entity_state(repos, user, entity_type, entity_id):
    if not user:
        return {"userRating": 0, "isFavorite": False}
    user_id = user.get("_id") or user.get("id")
    cache = _cache()
    cache_key = f"entity_state:{user_id}:{entity_type}:{entity_id}"
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        return cached
    rating = repos.ratings.find_user_rating(entity_type, entity_id, user_id)
    state = {
        "userRating": rating.get("rating", 0) if rating else 0,
        "isFavorite": repos.favorites.exists(user, entity_id),
    }
    if cache:
        cache.set(cache_key, state, ttl=90)
    return state


def _rating_summary(repos, entity_type, entity_id):
    return repos.ratings.summarize_entity(entity_type, entity_id)


def _comment_count(repos, entity_type, entity_id):
    try:
        return repos.comments.count_for_entity(entity_type, entity_id)
    except Exception:
        return 0


def _is_plus(user):
    if not user:
        return False
    return user.get("plan") == "plus"


def _entity_card(row):
    metadata = row.get("metadata") or {}
    entity_type = row.get("entity_type")
    spotify_id = row.get("spotify_id")
    base = {
        "id": spotify_id,
        "entityId": spotify_id,
        "entityType": entity_type,
        "name": row.get("name"),
        "title": row.get("name"),
        "image": row.get("image"),
        "cover_image": row.get("image"),
        "artist": row.get("artist"),
        "artists": [part.strip() for part in (row.get("artist") or "").split(",") if part.strip()],
        "album": row.get("album"),
        "url": row.get("spotify_url"),
        "release_date": metadata.get("release_date"),
        "total_tracks": metadata.get("total_tracks"),
        "popularity": metadata.get("popularity", 0),
        "genres": metadata.get("genres", []),
    }
    return base


def _entity_detail(row, entity_type, entity_id):
    metadata = (row or {}).get("metadata") or {}
    artist_names = [part.strip() for part in ((row or {}).get("artist") or "").split(",") if part.strip()]
    if entity_type == "song":
        return {
            "id": entity_id,
            "name": (row or {}).get("name") or entity_id,
            "artists": artist_names,
            "artist_ids": metadata.get("artist_ids") or [],
            "album": (row or {}).get("album"),
            "album_id": metadata.get("album_id"),
            "cover_image": (row or {}).get("image"),
            "duration_ms": metadata.get("duration_ms") or 0,
            "popularity": metadata.get("popularity", 0),
            "preview_url": metadata.get("preview_url"),
            "url": (row or {}).get("spotify_url"),
            "release_date": metadata.get("release_date"),
            "genres": metadata.get("genres", []),
            "followers": metadata.get("followers", 0),
        }
    if entity_type == "album":
        return {
            "id": entity_id,
            "name": (row or {}).get("name") or entity_id,
            "artists": artist_names,
            "artist_ids": metadata.get("artist_ids") or [],
            "cover_image": (row or {}).get("image"),
            "release_date": metadata.get("release_date"),
            "total_tracks": metadata.get("total_tracks") or len(metadata.get("tracks") or []),
            "url": (row or {}).get("spotify_url"),
            "tracks": metadata.get("tracks") or [],
        }
    return {
        "id": entity_id,
        "name": (row or {}).get("name") or entity_id,
        "image": (row or {}).get("image"),
        "genres": metadata.get("genres", []),
        "popularity": metadata.get("popularity", 0),
        "followers": metadata.get("followers", 0),
    }


@bp.route("/mobile/home", methods=["GET"])
@jwt_required()
@rate_limit(120)
def mobile_home():
    repos = _repos()
    user = _session_user(repos)
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404
    cache = _cache()
    cache_key = f"mobile:home:{user['_id']}"
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        return jsonify(cached), 200

    try:
        albums = [_entity_card(row) for row in repos.music_entities.recent_by_type("album", limit=40)]
        artists = [_entity_card(row) for row in repos.music_entities.recent_by_type("artist", limit=40)]
        songs = [_entity_card(row) for row in repos.music_entities.recent_by_type("song", limit=20)]
        top_rated = [{
            "entityId": item["_id"],
            "entityType": "song",
            "averageRating": round(item["averageRating"], 2) if item["averageRating"] else 0,
            "ratingCount": item["ratingCount"],
            "name": item.get("name") or item["_id"],
            "image": item.get("image"),
            "artist": item.get("artist"),
        } for item in repos.ratings.top_rated("song", 10)]

        following_ids = user.get("following", [])
        relevant_ids = list(set(following_ids + [str(user["_id"])]))
        activity_rows = repos.ratings.client.rpc("activity_feed", {
            "p_user_ids": relevant_ids,
            "p_limit": 10,
        })
        activity = [{
            "type": row.get("type"),
            "entityType": row.get("entity_type"),
            "entityId": row.get("entity_id"),
            "username": row.get("username") or "Usuario",
            "userPhoto": row.get("user_photo"),
            "text": row.get("text"),
            "rating": row.get("rating"),
            "name": row.get("name"),
            "image": row.get("image"),
            "artist": row.get("artist"),
            "timestamp": row.get("occurred_at"),
        } for row in activity_rows]

        payload = {
            "albums": albums[:20],
            "artists": artists[:20],
            "recentlyListened": songs[:10],
            "moreAlbums": albums[20:40],
            "moreArtists": artists[20:40],
            "topRated": top_rated,
            "activity": activity,
            "source": "read_model",
        }
        if cache:
            cache.set(cache_key, payload, ttl=180)
        return jsonify(payload), 200
    except Exception:
        current_app.logger.exception("Error building mobile home")
        return internal_error("Error al cargar Home.")


@bp.route("/mobile/entity/<entity_type>/<entity_id>", methods=["GET"])
@jwt_required()
@rate_limit(180)
def mobile_entity(entity_type, entity_id):
    if entity_type not in ("song", "album", "artist"):
        return json_error("Tipo de entidad inválido.", 400, code="invalid_entity_type")

    repos = _repos()
    user = _basic_user(repos)
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404
    cache = _cache()
    user_id = user.get("_id") or user.get("id")
    cache_key = f"mobile:entity:{user_id}:{entity_type}:{entity_id}"
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        return jsonify(cached), 200

    try:
        row = repos.music_entities.find(entity_type, entity_id)
        detail = _entity_detail(row, entity_type, entity_id)
        summary = _rating_summary(repos, entity_type, entity_id)
        detail.update(summary)
        detail.update(_entity_state(repos, user, entity_type, entity_id))
        detail["commentCount"] = _comment_count(repos, entity_type, entity_id)

        if entity_type == "artist":
            albums = []
            artist_name = detail.get("name")
            if artist_name:
                album_rows = repos.music_entities.client.select(
                    repos.music_entities.table,
                    entity_type="album",
                    artist_ilike=f"%{artist_name}%",
                    order="updated_at.desc",
                    limit=get_int_arg("albumLimit", 12, minimum=0, maximum=25),
                )
                albums = [_entity_card(album) for album in album_rows]
            payload = {"artist": detail, "albums": albums}
        else:
            payload = {entity_type: detail}

        if cache:
            cache.set(cache_key, payload, ttl=300)
        return jsonify(payload), 200
    except Exception:
        current_app.logger.exception("Error loading mobile entity")
        return internal_error("Error al cargar detalle.")


@bp.route("/mobile/premium/insights", methods=["GET"])
@jwt_required()
@rate_limit(90)
def mobile_premium_insights():
    repos = _repos()
    user = _basic_user(repos)
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404
    if not _is_plus(user):
        return jsonify({"isPlus": False, "message": "Plus requerido."}), 403

    cache = _cache()
    cache_key = f"mobile:premium:{user['_id']}:insights"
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
            "sync": {
                "lastSpotifySyncAt": user.get("last_spotify_sync_at"),
                "nextSpotifySyncAt": None,
                "canSyncNow": True,
            },
            "source": "read_model",
        }
        if cache:
            cache.set(cache_key, payload, ttl=300)
        return jsonify(payload), 200
    except Exception:
        current_app.logger.exception("Error loading mobile premium insights")
        return internal_error("Error al cargar insights.")
