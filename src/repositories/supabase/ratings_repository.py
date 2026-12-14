class SupabaseRatingsRepository:
    table = "ratings"

    def __init__(self, client):
        self.client = client

    def find_user_rating(self, entity_type, entity_id, user_id):
        return self._to_app_rating(self.client.select_one(
            self.table,
            entity_type=entity_type,
            entity_id=entity_id,
            user_id=str(user_id),
        ))

    def create(self, entity_type, entity_id, user_id, rating, name=None, image=None, artist=None):
        return self.client.insert_one(self.table, {
            "entity_type": entity_type,
            "entity_id": entity_id,
            "user_id": str(user_id),
            "rating": rating,
            "name": name,
            "image": image,
            "artist": artist,
        })

    def update_rating(self, entity_type, entity_id, user_id, rating, name=None, image=None, artist=None):
        payload = {"rating": rating}
        if name is not None:
            payload["name"] = name
        if image is not None:
            payload["image"] = image
        if artist is not None:
            payload["artist"] = artist
        return self.client.update(
            self.table,
            {"entity_type": entity_type, "entity_id": entity_id, "user_id": str(user_id)},
            payload,
        )

    def delete_rating(self, entity_type, entity_id, user_id):
        return self.client.delete(
            self.table,
            entity_type=entity_type,
            entity_id=entity_id,
            user_id=str(user_id),
        )

    def summarize_entity(self, entity_type, entity_id):
        distribution = {str(value): 0 for value in range(1, 11)}
        summary = self.client.rpc("rating_summary", {
            "p_entity_type": entity_type,
            "p_entity_id": str(entity_id),
        }) or {}

        rating_distribution = summary.get("ratingDistribution") or {}
        distribution.update({str(key): int(value or 0) for key, value in rating_distribution.items()})

        return {
            "averageRating": summary.get("averageRating") or 0,
            "ratingCount": summary.get("ratingCount") or 0,
            "ratingDistribution": distribution,
        }

    def for_authors(self, entity_type, entity_id, author_ids):
        if not author_ids:
            return {}
        rows = self.client.select(
            self.table, columns="user_id,rating", entity_type=entity_type, entity_id=entity_id,
            user_id_in=",".join(sorted(author_ids)),
        )
        return {str(row["user_id"]): row["rating"] for row in rows}

    def song_ratings_for_user(self, song_ids, user_id):
        # Keep PostgREST URLs small even on boxed sets. Never fetch other listeners.
        ids = list(dict.fromkeys(str(value) for value in song_ids if value))
        ratings = {}
        for offset in range(0, len(ids), 75):
            batch = ids[offset:offset + 75]
            if any(not value.replace("-", "").replace("_", "").isalnum() for value in batch):
                raise ValueError("Invalid song identifier")
            rows = self.client.select(
                self.table, columns="entity_id,rating", entity_type="song",
                user_id=str(user_id), entity_id_in=",".join(batch),
            )
            ratings.update({row["entity_id"]: row["rating"] for row in rows})
        return ratings

    def rated_entity_ids(self, entity_type, entity_ids, user_id):
        if not entity_ids:
            return set()
        rows = self.client.select(
            self.table, columns="entity_id", entity_type=entity_type,
            user_id=str(user_id), entity_id_in=",".join(entity_ids),
        )
        return {row["entity_id"] for row in rows}

    def credit_rated_work(self, kind, work, artists):
        self.client.rpc("credit_rated_work", {"p_kind": kind, "p_work": work, "p_artists": artists})

    def profile_ratings(self, user_id):
        return self.client.rpc("songbox_profile_ratings", {"p_user_id": str(user_id)})

    def artist_highlights(self, artist_id):
        return self.client.rpc("songbox_artist_highlights", {"p_artist": artist_id})

    def community_chart(self, entity_type, limit, filters):
        return self.client.rpc("songbox_community_chart", {
            "p_entity_type": entity_type, "p_limit": limit,
            "p_sort": filters["sort"], "p_days": filters["days"],
            "p_votes": filters["minVotes"], "p_genre": filters["genre"],
            "p_decade": filters["decade"],
        })

    def top_rated(self, entity_type, limit=20):
        rows = self.client.rpc("top_rated_entities", {
            "p_entity_type": entity_type,
            "p_limit": limit,
        })
        return [{
            "_id": row["entity_id"],
            "averageRating": float(row["average_rating"]),
            "ratingCount": int(row["rating_count"]),
            "name": row.get("name"),
            "image": row.get("image"),
            "artist": row.get("artist"),
        } for row in rows]

    def _to_app_rating(self, rating):
        if not rating:
            return None

        return {
            "entityType": rating["entity_type"],
            "entityId": rating["entity_id"],
            "userId": rating["user_id"],
            "rating": rating["rating"],
            "name": rating.get("name"),
            "image": rating.get("image"),
            "artist": rating.get("artist"),
        }
