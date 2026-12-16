from copy import deepcopy

from flask import current_app, jsonify, request
from flask_jwt_extended import get_jwt_identity, jwt_required

from ...services.artist_highlights import artist_highlights, credit_work
from ...services.artist_releases import (
    artist_release_page_from_db,
    artist_release_page_from_spotify,
    artist_release_preview,
    enqueue_artist_release_refresh,
)
from ...services.catalog_cards import (
    ENTITY_TYPES,
    SPOTIFY_ID,
    enrich_saved_favorites,
    remember_catalog_cards,
)
from ...services.catalog_limits import remaining_pause
from ...services.music_catalog import (
    ensure_album_tracks,
    entity_card,
    get_spotify_app_token,
    is_displayable_card,
    is_incomplete_entity,
    looks_like_raw_id,
    resolve_music_entity,
)
from ...spotify_integration import get_valid_spotify_token
from ...utils.api import get_int_arg, internal_error, json_error, rate_limit, retry_error
from ...utils.cache import (
    MOBILE_CACHE_VERSION,
    CacheBuildBusy,
    entity_state_cache_key,
    get_or_build,
    mobile_entity_public_cache_key,
)
from ...utils.catalog_market import get_catalog_market
from ...utils.perf import elapsed_ms, log_perf, now_ms
from ...utils.session import get_basic_user, get_cache, get_repositories


@jwt_required()
@rate_limit(60)
def mobile_catalog_cards():
    payload = request.get_json(silent=True)
    items = payload.get("items") if isinstance(payload, dict) else None
    if not isinstance(items, list) or not 1 <= len(items) <= 12:
        return jsonify(message="Se requieren entre 1 y 12 referencias."), 400
    unique = {}
    for item in items:
        kind = item.get("entityType") if isinstance(item, dict) else None
        key = item.get("entityId") if isinstance(item, dict) else None
        if kind not in ENTITY_TYPES or not isinstance(key, str) or not SPOTIFY_ID.fullmatch(key):
            return jsonify(message="Referencia de catálogo inválida."), 400
        unique[kind, key] = {"entityType": kind, "entityId": key}
    repos = get_repositories()
    if not get_basic_user(repos):
        return jsonify(message="Usuario no encontrado."), 404
    cards = enrich_saved_favorites(list(unique.values()), repos, get_cache(), get_catalog_market())
    fields = ("entityType", "entityId", "name", "image")
    return jsonify(items=[{key: card.get(key) for key in fields} for card in cards])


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
            **({"playbackAvailable": metadata["playback_available"]} if isinstance(metadata.get("playback_available"), bool) else {}),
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
            "albumType": metadata.get("albumType"),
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


def _build_entity_public_payload(repos, entity_type, entity_id, access_token=None, market=None):
    kwargs = {"market": market} if market else {}
    row = resolve_music_entity(repos, entity_type, entity_id, access_token=access_token, **kwargs)
    name = (row or {}).get("name")
    if not name or name == entity_id or looks_like_raw_id(name):
        return None, False

    if entity_type == "album":
        row = ensure_album_tracks(repos, row, entity_id, access_token, **kwargs)
    detail = _entity_detail(row, entity_type, entity_id)
    cacheable = not is_incomplete_entity(row, entity_type, entity_id)
    if entity_type == "album":
        cacheable = cacheable and len(detail["tracks"]) >= int(detail["total_tracks"])
    detail.update(repos.ratings.summarize_entity(entity_type, entity_id))
    if detail.get("ratingCount"):
        credit_work(repos, entity_type, entity_id, detail)
    detail["commentCount"] = _comment_count(repos, entity_type, entity_id)

    if entity_type == "artist":
        artist_name = detail.get("name")
        preview = artist_release_preview(repos, entity_id, access_token, per_type=8, **kwargs)
        cacheable = cacheable and not preview.get("unavailable")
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
        return {"artist": detail, "albums": albums, "singles": singles, "albumCount": album_count, "singleCount": single_count, "releaseSource": preview.get("source"), "_albumLimitApplies": used_catalog_fallback}, cacheable
    return {entity_type: detail}, cacheable


def _fallback_entity_payload(repos, user, entity_type, entity_id):
    state = _entity_state(repos, user, entity_type, entity_id)
    count = _comment_count(repos, entity_type, entity_id)
    if not (state["userRating"] or state["isFavorite"] or isinstance(count, int) and count > 0):
        return None

    labels = {"song": "Canción del catálogo", "album": "Álbum del catálogo", "artist": "Artista del catálogo"}
    detail = _entity_detail({"name": labels[entity_type]}, entity_type, entity_id)
    detail.update(repos.ratings.summarize_entity(entity_type, entity_id))
    detail.update(state, commentCount=count, catalogUnavailable=True)
    if entity_type == "song":
        detail["playbackAvailable"] = False
    if entity_type == "artist":
        return {"artist": detail, "albums": [], "singles": [], "albumCount": 0, "singleCount": 0}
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
    market = get_catalog_market(default=None)
    public_cache_key = mobile_entity_public_cache_key(entity_type, entity_id, market, cache=cache)

    public_cache_hit = True

    def load_public():
        nonlocal public_cache_hit
        public_cache_hit = False
        identity = get_jwt_identity()
        access_token = get_spotify_app_token() if market else (get_valid_spotify_token(identity, repos.users) or get_spotify_app_token())
        result, cacheable = _build_entity_public_payload(repos, entity_type, entity_id, access_token=access_token, market=market)
        if market and cacheable:
            remember_catalog_cards(cache, market, entity_type, [result[entity_type]])
        return result, cacheable

    try:
        public_payload = get_or_build(cache, public_cache_key, load_public, ttl=600, wait_seconds=3.5)
        if public_payload is None:
            saved = _fallback_entity_payload(repos, user, entity_type, entity_id)
            if saved is not None:
                return jsonify(saved), 200
            return retry_error("No pudimos cargar esta ficha del catálogo. Inténtalo de nuevo.",
                               "catalog_entity_unavailable", remaining_pause(cache) or 3)

        payload = deepcopy(public_payload)
        if payload.pop("_albumLimitApplies", False):
            limit = get_int_arg("albumLimit", 24, minimum=0, maximum=50)
            payload["albums"] = payload["albums"][:limit]
            payload["albumCount"] = len(payload["albums"])
        detail = payload.get(entity_type)
        if detail:
            detail.update(_entity_state(repos, user, entity_type, entity_id))
            # Private data belongs only in this request's deep copy.
            if entity_type == "album" and detail.get("tracks"):
                ids = [t.get("id") or t.get("entityId") or t.get("song_id") for t in detail["tracks"]]
                try:
                    detail["trackRatings"] = repos.ratings.song_ratings_for_user(ids, user.get("_id") or user["id"])
                except Exception:
                    current_app.logger.warning("Album track ratings unavailable")
                    detail["trackRatings"] = None

        log_perf("mobile_entity", duration_ms=elapsed_ms(started), public_cache_hit=public_cache_hit, entity_type=entity_type)
        return jsonify(payload), 200
    except CacheBuildBusy:
        return retry_error("La ficha se está actualizando.", "catalog_entity_busy", 1)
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
    market = get_catalog_market(default=None)
    if market:
        cache_key = f"{cache_key}:market:{market}"
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        log_perf("mobile_artist_releases", duration_ms=elapsed_ms(started), cache_hit=True, release_type=release_type)
        return jsonify(cached), 200

    try:
        payload = artist_release_page_from_db(repos, artist_id, release_type=release_type, limit=limit, offset=offset)
        if payload["releases"]:
            enqueue_artist_release_refresh(repos, artist_id)
        else:
            identity = get_jwt_identity()
            access_token = get_spotify_app_token() if market else (get_valid_spotify_token(identity, repos.users) or get_spotify_app_token())
            payload = artist_release_page_from_spotify(repos, artist_id, access_token, release_type=release_type, limit=limit, offset=offset, **({"market": market} if market else {}))
            if payload.get("unavailable"):
                return retry_error("Los lanzamientos no están disponibles en este momento.",
                                   "catalog_unavailable", remaining_pause(cache) or 3)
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


@jwt_required()
@rate_limit(90)
def mobile_artist_highlights(artist_id):
    repos = get_repositories()
    if not get_basic_user(repos):
        return jsonify({"message": "Usuario no encontrado."}), 404
    try:
        return jsonify(artist_highlights(repos, get_cache(), artist_id, get_catalog_market()))
    except Exception:
        current_app.logger.exception("Error loading artist highlights")
        return internal_error("No se pudieron cargar las calificaciones de la comunidad.")
