"""Build the existing Wrapped response using exact UTC month boundaries."""

from collections import Counter
from datetime import datetime, timezone


_ENTITY_TYPES = ("song", "album", "artist")
_COLUMNS = "id,entity_type,entity_id,name,image,artist,created_at"


def wrapped_cache_prefix(user_id):
    return f"wrapped:monthly:v2:{user_id}:"


def _shift_month(start, delta):
    year, month_index = divmod(start.year * 12 + start.month - 1 + delta, 12)
    return datetime(year, month_index + 1, 1, tzinfo=timezone.utc)


def _normalize(row):
    return {
        "entityType": row["entity_type"],
        "entityId": row["entity_id"],
        "name": row.get("name"),
        "image": row.get("image"),
        "artist": row.get("artist"),
        "timestamp": row["created_at"],
    }


def build_monthly_wrapped(repos, user_id, start):
    previous = _shift_month(start, -1)
    end = _shift_month(start, 1)
    ratings, favorites = repos.ratings.client, repos.favorites.client

    def month(client, table, since, until):
        columns = _COLUMNS + (",rating" if table == "ratings" else "")
        return list(client.iter_created_range(table, user_id, since, until, columns=columns))

    current_ratings = month(ratings, "ratings", start, end)
    previous_ratings = month(ratings, "ratings", previous, start)
    current_favorites = month(favorites, "favorites", start, end)
    previous_favorites = month(favorites, "favorites", previous, start)
    favorite_counts = {
        key: count for key in _ENTITY_TYPES
        if (count := favorites.count_exact("favorites", columns="id", user_id=user_id, entity_type=key))
    }

    def entity_counts(rows):
        return Counter(row["entity_type"] for row in rows)

    def dominant(counts):
        return min(counts, key=lambda key: (-counts[key], key)) if counts else None

    def average(rows):
        return sum(row["rating"] for row in rows) / len(rows) if rows else 0

    current_counts = entity_counts(current_ratings)
    previous_counts = entity_counts(previous_ratings)
    artist_counts = Counter()
    for item in current_ratings + current_favorites:
        if item["entity_type"] == "artist" and item.get("name"):
            artist_counts[item["name"]] += 1
        artist_counts.update(part.strip() for part in (item.get("artist") or "").split(",") if part.strip())

    # Stable sort preserves database (created_at, id) ordering for ties.
    top = sorted(current_ratings, key=lambda row: row["rating"], reverse=True)[:5]
    artists = sorted(artist_counts.items(), key=lambda item: (-item[1], item[0]))[:5]
    return {
        "month": start.strftime("%Y-%m"),
        "summary": {
            "ratingsCount": len(current_ratings),
            "averageRating": round(average(current_ratings), 2),
            "favoritesCount": sum(favorite_counts.values()),
            "newFavoritesCount": len(current_favorites),
            "topEntityType": dominant(current_counts),
        },
        "comparison": {
            "previousMonth": previous.strftime("%Y-%m"),
            "hasPrevious": bool(previous_ratings or previous_favorites),
            "ratingsDelta": len(current_ratings) - len(previous_ratings),
            "averageRatingDelta": round(average(current_ratings) - average(previous_ratings), 2),
            "newFavoritesDelta": len(current_favorites) - len(previous_favorites),
            "dominantTypeChanged": dominant(current_counts) != dominant(previous_counts),
        },
        "ratingsByType": dict(current_counts),
        "favoritesByType": favorite_counts,
        "topArtists": [{"name": name, "count": count} for name, count in artists],
        "topRated": [{**_normalize(row), "rating": row["rating"]} for row in top],
        "recentFavorites": [_normalize(row) for row in current_favorites[:5]],
    }
