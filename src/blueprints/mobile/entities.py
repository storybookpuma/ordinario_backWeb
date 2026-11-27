from copy import deepcopy

from flask import current_app, jsonify, request
from flask_jwt_extended import get_jwt_identity, jwt_required

from ...services.artist_releases import (
    artist_release_page_from_db,
    artist_release_page_from_spotify,
    artist_release_preview,
    enqueue_artist_release_refresh,
)
from ...services.music_catalog import (
    ensure_album_tracks,
    entity_card,
    get_spotify_app_token,
    is_displayable_card,
    looks_like_raw_id,
    resolve_music_entity,
)
from ...spotify_integration import get_valid_spotify_token
from ...utils.api import get_int_arg, internal_error, json_error, rate_limit
from ...utils.cache import MOBILE_CACHE_VERSION, entity_state_cache_key, mobile_entity_public_cache_key
from ...utils.perf import elapsed_ms, log_perf, now_ms
from ...utils.session import get_basic_user, get_cache, get_repositories


def _entity_state(repos, user, entity_type, entity_id):
    if not user:
        return {"userRating": 0, "isFavorite": False}
    user_id = user.get("_id") or user.get("id")
    cache = get_cache()
    cache_key = entity_state_cache_key(user_id, entity_type, entity_id)
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        return cached
    rating = repos.ratings.find_user_rating(entity_type, entity_id, user_id)
    state = {
        "userRating": rating.get("rating", 0) if rating else 0,
        "isFavorite": repos.favorites.exists(user, entity_type, entity_id),
    }
    if cache:
        cache.set(cache_key, state, ttl=90)
    return state


def _comment_count(repos, entity_type, entity_id):
    try:
        return repos.comments.count_for_entity(entity_type, entity_id)
    except Exception:
        return 0


def _entity_detail(row, entity_type, entity_id):
    metadata = (row or {}).get("metadata") or {}
    artist_names = [part.strip() for part in ((row or {}).get("artist") or "").split(",") if part.strip()]
    fallback_names = {"song": "Unknown Song", "album": "Unknown Album", "artist": "Unknown Artist"}
    name = (row or {}).get("name")
    if not name or name == entity_id or looks_like_raw_id(name):
        name = fallback_names.get(entity_type, "Unknown")
    if entity_type == "song":
        return {
            "id": entity_id,
            "name": name,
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
            "name": name,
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
        "name": name,
        "image": (row or {}).get("image"),
        "genres": metadata.get("genres", []),
        "popularity": metadata.get("popularity", 0),
        "followers": metadata.get("followers", 0),
    }


def _build_entity_public_payload(repos, entity_type, entity_id, access_token=None):
    row = resolve_music_entity(repos, entity_type, entity_id, access_token=access_token)
    if entity_type == "album":
        row = ensure_album_tracks(repos, row, entity_id, access_token)
    detail = _entity_detail(row, entity_type, entity_id)
    detail.update(repos.ratings.summarize_entity(entity_type, entity_id))
    detail["commentCount"] = _comment_count(repos, entity_type, entity_id)

    if entity_type == "artist":
        artist_name = detail.get("name")
        preview = artist_release_preview(repos, entity_id, access_token, per_type=8)
        albums = preview["albums"]
        singles = preview["singles"]
        album_count = preview["albumCount"]
        single_count = preview["singleCount"]
        used_catalog_fallback = not albums and bool(artist_name) and not artist_name.startswith("Unknown")
        if used_catalog_fallback:
            album_rows = repos.music_entities.client.select(
                repos.music_entities.table,
                entity_type="album",
                artist_ilike=f"%{artist_name}%",
                order="updated_at.desc",
                limit=50,
            )
            albums = [card for card in (entity_card(album) for album in album_rows) if is_displayable_card(card)]
            album_count = len(albums)
        return {"artist": detail, "albums": albums, "singles": singles, "albumCount": album_count, "singleCount": single_count, "releaseSource": preview.get("source"), "_albumLimitApplies": used_catalog_fallback}
    return {entity_type: detail}


@jwt_required()
@rate_limit(180)
def mobile_entity(entity_type, entity_id):
    started = now_ms()
    if entity_type not in ("song", "album", "artist"):
        return json_error("Tipo de entidad inválido.", 400, code="invalid_entity_type")

    repos = get_repositories()
    user = get_basic_user(repos)
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404
    cache = get_cache()
    public_cache_key = mobile_entity_public_cache_key(entity_type, entity_id)

    try:
        public_payload = cache.get(public_cache_key) if cache else None
        public_cache_hit = public_payload is not None
        if public_payload is None:
            identity = get_jwt_identity()
            access_token = get_valid_spotify_token(identity, repos.users) or get_spotify_app_token()
            public_payload = _build_entity_public_payload(repos, entity_type, entity_id, access_token=access_token)
            if cache:
                cache.set(public_cache_key, public_payload, ttl=600)

        payload = deepcopy(public_payload)
        if payload.pop("_albumLimitApplies", False):
            limit = get_int_arg("albumLimit", 24, minimum=0, maximum=50)
            payload["albums"] = payload["albums"][:limit]
            payload["albumCount"] = len(payload["albums"])
        detail = payload.get(entity_type)
        if detail:
            detail.update(_entity_state(repos, user, entity_type, entity_id))

        log_perf("mobile_entity", duration_ms=elapsed_ms(started), public_cache_hit=public_cache_hit, entity_type=entity_type)
        return jsonify(payload), 200
    except Exception:
        current_app.logger.exception("Error loading mobile entity")
        return internal_error("Error al cargar detalle.")


@jwt_required()
@rate_limit(180)
def mobile_artist_releases(artist_id):
    started = now_ms()
    release_type = request.args.get("type", "albums")
    if release_type not in ("albums", "singles"):
        return json_error("Tipo de lanzamiento inválido.", 400, code="invalid_release_type")
    limit = get_int_arg("limit", 30, minimum=1, maximum=50)
    offset = get_int_arg("offset", 0, minimum=0, maximum=1000)

    repos = get_repositories()
    user = get_basic_user(repos)
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404

    cache = get_cache()
    cache_key = f"mobile:artist_releases:{MOBILE_CACHE_VERSION}:{artist_id}:{release_type}:{limit}:{offset}"
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        log_perf("mobile_artist_releases", duration_ms=elapsed_ms(started), cache_hit=True, release_type=release_type)
        return jsonify(cached), 200

    try:
        identity = get_jwt_identity()
        access_token = get_valid_spotify_token(identity, repos.users) or get_spotify_app_token()
        payload = artist_release_page_from_db(repos, artist_id, release_type=release_type, limit=limit, offset=offset)
        if payload["releases"]:
            enqueue_artist_release_refresh(repos, artist_id)
        else:
            payload = artist_release_page_from_spotify(repos, artist_id, access_token, release_type=release_type, limit=limit, offset=offset)
            payload["source"] = "spotify_live"
        payload["type"] = release_type
        payload["limit"] = limit
        payload["offset"] = offset
        if cache:
            cache.set(cache_key, payload, ttl=1800)
        log_perf("mobile_artist_releases", duration_ms=elapsed_ms(started), cache_hit=False, release_type=release_type, source=payload.get("source"))
        return jsonify(payload), 200
    except Exception:
        current_app.logger.exception("Error loading mobile artist releases")
        return internal_error("Error al cargar lanzamientos.")
