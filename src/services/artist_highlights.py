"""Associate rated works with server-verified credits, never a client-supplied artist name."""

import logging

from redis.exceptions import RedisError
from requests import RequestException

from ..utils.cache import mobile_entity_public_cache_key
from ..utils.catalog_market import get_catalog_market
from .catalog_cards import enrich_saved_favorites
from .music_catalog import looks_like_raw_id

logger = logging.getLogger(__name__)


def credit_work(repos, kind, work_id, detail):
    if kind not in ("song", "album") or detail.get("id") != work_id:
        return
    if kind == "album" and detail.get("albumType") != "album":
        return
    artists = detail.get("artist_ids")
    if not isinstance(artists, list) or not artists:
        return
    try:
        repos.ratings.credit_rated_work(kind, work_id, artists)
    except (RequestException, ValueError):
        # A subsequent detail refresh repairs missed credits without retrying a vote.
        logger.warning("Could not index artist credits", exc_info=True)


def credit_cached_vote(repos, cache, kind, work_id):
    if not cache or kind not in ("song", "album"):
        return
    try:
        key = mobile_entity_public_cache_key(kind, work_id, get_catalog_market(None), cache=cache)
        detail = (cache.get(key) or {}).get(kind) or {}
        credit_work(repos, kind, work_id, detail)
    except RedisError:
        logger.warning("Artist credit cache unavailable", exc_info=True)


def artist_highlights(repos, cache, artist_id, market):
    rows = repos.ratings.artist_highlights(artist_id)
    cards = enrich_saved_favorites(rows, repos, cache, market)
    result = {"songs": [], "albums": []}
    for card in cards:
        if looks_like_raw_id(card.get("name")) or card["name"] == card["entityId"]:
            continue
        result[card["entityType"] + "s"].append(card)
    return result
