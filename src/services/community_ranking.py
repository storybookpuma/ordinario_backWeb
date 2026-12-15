"""Build the community ranking from the database and shared catalog only."""

import hashlib
import json

from ..utils.cache import get_or_build, scoped_key
from .music_catalog import looks_like_raw_id


def cached_chart(repos, cache, entity_type, limit):
    key = scoped_key(cache, f"charts:top_rated:v2:{entity_type}:", str(limit))

    def build():
        ranked = build_community_ranking(repos, entity_type, limit)
        return [{k: v for k, v in item.items() if k != "entityType"} for item in ranked], True

    return get_or_build(cache, key, build, ttl=600)


def build_community_ranking(repos, entity_type, limit, *, include_unlabeled=True):
    ranked = repos.ratings.top_rated(entity_type, limit)
    rows = repos.music_entities.find_many(entity_type, [item["_id"] for item in ranked]) if ranked else []
    catalog = {row["spotify_id"]: row for row in rows}
    results = []
    for item in ranked:
        entity_id = item["_id"]
        row = catalog.get(entity_id, {})
        name = row.get("name")
        if not name or name == entity_id or looks_like_raw_id(name):
            name = item.get("name")
        if not include_unlabeled and (not name or name == entity_id or looks_like_raw_id(name)):
            continue
        results.append({
            "entityId": entity_id,
            "entityType": entity_type,
            "averageRating": round(item["averageRating"], 2),
            "ratingCount": item["ratingCount"],
            "name": name or entity_id,
            "image": row.get("image") or item.get("image"),
            "artist": row.get("artist") or item.get("artist"),
        })
    return results


def chart_filters(args):
    """Keep older clients on their exact historical ordering and response."""
    if not any(key in args for key in ("sort", "days", "minVotes", "genre", "decade")):
        return None
    order = args.get("sort", "weighted")
    days = int(args.get("days", 0))
    votes = int(args.get("minVotes", 1))
    genre = args.get("genre", "").strip() or None
    decade = int(args["decade"]) if "decade" in args else None
    if (order not in ("weighted", "average", "votes", "reviews")
            or days not in (0, 7, 30, 365) or votes not in (1, 5, 10, 25, 50, 100)
            or (genre and (len(genre) > 40 or not genre.isprintable()))
            or (decade is not None and decade not in range(1800, 2100, 10))):
        raise ValueError("Invalid chart filters")
    return {"sort": order, "days": days, "minVotes": votes, "genre": genre, "decade": decade}


def filtered_chart(repos, cache, entity_type, limit, filters):
    signature = hashlib.sha256(json.dumps(filters, sort_keys=True).encode()).hexdigest()
    key = scoped_key(cache, f"charts:top_rated:v2:{entity_type}:", f"community:{limit}:{signature}")

    def build():
        page = repos.ratings.community_chart(entity_type, limit, filters)
        if not isinstance(page, dict) or any(not isinstance(page.get(k), list) for k in ("items", "genres", "decades")):
            raise ValueError("Malformed ranking page")
        # Avoid creating a cache entry for every arbitrary genre supplied by clients.
        return page, not filters["genre"] or filters["genre"] in page["genres"]

    return get_or_build(cache, key, build, ttl=120)
