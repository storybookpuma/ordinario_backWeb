class SupabaseRatingsRepository:
    table = "ratings"

    def __init__(self, client):
        self.client = client

    def ensure_indexes(self):
        return None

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

    def list_for_entity(self, entity_type, entity_id):
        rows = self.client.select(self.table, entity_type=entity_type, entity_id=entity_id)
        return [self._to_app_rating(row) for row in rows]

    def rated_entity_ids(self, entity_type, entity_ids, user_id):
        if not entity_ids:
            return set()
        rows = self.client.select(
            self.table, columns="entity_id", entity_type=entity_type,
            user_id=str(user_id), entity_id_in=",".join(entity_ids),
        )
        return {row["entity_id"] for row in rows}

    def top_rated(self, entity_type, limit=20):
        try:
            rows = self.client.rpc("top_rated_entities", {
                "p_entity_type": entity_type,
                "p_limit": limit,
            }) or []
            return [{
                "_id": row["entity_id"],
                "averageRating": row.get("average_rating") or 0,
                "ratingCount": row.get("rating_count") or 0,
                "name": row.get("name"),
                "image": row.get("image"),
                "artist": row.get("artist"),
            } for row in rows]
        except Exception:
            pass

        rows = self.client.select(self.table, entity_type=entity_type, limit=1000)
        grouped = {}
        for row in rows:
            eid = row["entity_id"]
            if eid not in grouped:
                grouped[eid] = {"ratings": [], "count": 0, "name": row.get("name"), "image": row.get("image"), "artist": row.get("artist")}
            grouped[eid]["ratings"].append(row["rating"])
            grouped[eid]["count"] += 1

        results = []
        for eid, data in grouped.items():
            avg = sum(data["ratings"]) / len(data["ratings"])
            results.append({
                "_id": eid,
                "averageRating": avg,
                "ratingCount": data["count"],
                "name": data["name"],
                "image": data["image"],
                "artist": data["artist"],
            })

        results.sort(key=lambda x: (-x["averageRating"], -x["ratingCount"]))
        return results[:limit]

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
