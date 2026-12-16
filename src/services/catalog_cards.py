"""Short-lived display cards. Saved favorites keep their original identity."""

import logging
import re

import spotipy
from redis.exceptions import RedisError
from requests import RequestException

from .catalog_limits import catalog_call, catalog_client
from .music_catalog import get_spotify_app_token, spotify_image

logger = logging.getLogger(__name__)
CARD_TTL = 300
MISS_TTL = 45
PROVIDER_BUDGET = 2
ENTITY_TYPES = ("album", "artist", "song")
SAFE_ID = re.compile(r"[A-Za-z0-9_-]{1,120}\Z")
SPOTIFY_ID = re.compile(r"[A-Za-z0-9]{22}\Z")


def _key(market, kind, entity_id):
    return f"catalog:card:v1:{market}:{kind}:{entity_id}"


def _display_fields(card):
    artists = card.get("artists") or []
    return {
        "name": card.get("name"),
        "image": card.get("image") or card.get("cover_image"),
        "artist": card.get("artist") or ", ".join(artists) or None,
    }


def remember_catalog_cards(cache, market, kind, cards):
    if not cache:
        return
    values = {}
    for card in cards:
        entity_id = card.get("id")
        if entity_id and card.get("name"):
            values[_key(market, kind, entity_id)] = _display_fields(card)
    try:
        if values:
            cache.set_many(values, ttl=CARD_TTL)
    except RedisError:
        logger.debug("Could not cache catalog cards", exc_info=True)


def _from_provider(client, market, kind, entity_id):
    if kind == "artist":
        row = catalog_call(client.artist, entity_id)
    elif kind == "album":
        row = catalog_call(client.album, entity_id, market=market)
    else:
        row = catalog_call(client.track, entity_id, market=market)
    images = (row.get("album") or {}).get("images") if kind == "song" else row.get("images")
    artists = [artist["name"] for artist in row.get("artists") or [] if artist.get("name")]
    return _display_fields({"name": row.get("name"), "image": spotify_image(images), "artists": artists})


def _fill_cold_cards(cache, market, pending):
    """Dev Mode lacks batch ID endpoints. Bound cold work across the whole shelf."""
    release = None
    try:
        acquire = getattr(cache, "acquire_build_lock", None)
        if acquire:
            release = acquire(f"catalog:favorite-cold:{market}", wait_seconds=0, lease_seconds=12)
            if release is None:
                return {}
        keys = [_key(market, *item) for item in pending]
        found = cache.get_many(keys)
        unresolved = [item for item, key in zip(pending, keys, strict=True) if key not in found]
        if not unresolved or cache.get("catalog:favorite-cooldown"):
            return found

        token = get_spotify_app_token()
        if not token:
            return found
        client = catalog_client(token, timeout=2)
        for kind, entity_id in unresolved[:PROVIDER_BUDGET]:
            key = _key(market, kind, entity_id)
            try:
                card = _from_provider(client, market, kind, entity_id)
            except (spotipy.SpotifyException, RequestException) as error:
                if getattr(error, "http_status", None) in (400, 404):
                    cache.set(key, {}, ttl=MISS_TTL)
                    continue
                retry_after = (getattr(error, "headers", None) or {}).get("Retry-After", MISS_TTL)
                try:
                    delay = int(retry_after)
                except (TypeError, ValueError):
                    delay = MISS_TTL
                cache.set("catalog:favorite-cooldown", True, ttl=max(MISS_TTL, delay))
                break
            cache.set(key, card if card.get("name") else {}, ttl=CARD_TTL if card.get("image") else MISS_TTL)
            found[key] = card
        return found
    except RedisError:
        return {}
    finally:
        if release:
            release()


def enrich_saved_favorites(favorites, repos, cache, market):
    if not favorites:
        return favorites

    favorites = [
        {**item, "name": None} if item.get("name") == item.get("entityId") else item
        for item in favorites
    ]
    pending = list(dict.fromkeys(
        (item["entityType"], item["entityId"]) for item in favorites
        if (not item.get("image") or not item.get("name")) and item.get("entityType") in ENTITY_TYPES
        and isinstance(item.get("entityId"), str) and SAFE_ID.fullmatch(item["entityId"])
    ))
    if not pending:
        return favorites
    try:
        cards = cache.get_many([_key(market, *item) for item in pending]) if cache else {}
    except RedisError:
        cache = None
        cards = {}

    saved_by_id = {(item.get("entityType"), item.get("entityId")): item for item in favorites}

    def needs_metadata(identity, card):
        saved = saved_by_id[identity]
        name = saved.get("name") or card.get("name")
        return not name or name == identity[1] or not (saved.get("image") or card.get("image"))

    local = {}
    for kind in ENTITY_TYPES:
        ids = [entity_id for entity_type, entity_id in pending
               if entity_type == kind and needs_metadata((kind, entity_id), cards.get(_key(market, kind, entity_id), {}))]
        if ids:
            try:
                for start in range(0, len(ids), 100):
                    rows = repos.music_entities.find_many(kind, ids[start:start + 100], display_only=True)
                    for row in rows:
                        local[(kind, row["spotify_id"])] = {
                            field: row.get(field) for field in ("name", "image", "artist")
                        }
            except RequestException:
                logger.warning("Could not read local favorite cards", exc_info=True)

    cold = [item for item in pending if _key(market, *item) not in cards
            and needs_metadata(item, local.get(item, {})) and SPOTIFY_ID.fullmatch(item[1])]
    if cold and cache:
        cards.update(_fill_cold_cards(cache, market, cold))

    enriched = []
    for item in favorites:
        identity = (item.get("entityType"), item.get("entityId"))
        available = [local.get(identity, {}), cards.get(_key(market, *identity), {})]
        fields = {key: value for card in available for key, value in card.items() if value}
        if fields.get("name") == identity[1]:
            fields.pop("name", None)
        enriched.append({**item, **{key: value for key, value in fields.items() if not item.get(key)}})
    return enriched
