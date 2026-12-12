"""Build the community ranking from the database and shared catalog only."""

from .music_catalog import looks_like_raw_id
from ..utils.cache import get_or_build, scoped_key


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
