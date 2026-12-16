class SupabaseFavoritesRepository:
    table = "favorites"

    def __init__(self, client):
        self.client = client

    def list_for_user(self, user, *, limit=None):
        return self.list_with_total(user, limit=limit)[0]

    def list_with_total(self, user, *, limit=None):
        if not user:
            return [], 0
        favorites, total = [], None
        for rows, page_total in self.client.created_pages(
            self.table, user_id=user["_id"], columns="id,created_at,entity_type,entity_id,name,image,artist",
            limit=limit, count_first=True,
        ):
            total = page_total
            favorites.extend(self._to_app_favorite(row) for row in rows)
        if total is None and (limit is None or len(favorites) < limit):
            total = len(favorites)
        return favorites, total

    def pending_for_user(self, user_id):
        rows = self.client.rpc("songbox_pending_favorites", {"p_user_id": str(user_id)})
        return [self._to_app_favorite(row) for row in rows]

    def count_for_user(self, user_id):
        return self.client.count_exact(self.table, user_id=str(user_id))

    def list_for_users(self, user_ids):
        # Suggestions compare identities and counts only. Keep URL and payload bounded.
        grouped = {str(user_id): [] for user_id in user_ids if user_id}
        ids = list(grouped)
        for start in range(0, len(ids), 50):
            for rows, _ in self.client.created_pages(
                self.table, user_id_in=",".join(ids[start:start + 50]),
                columns="id,created_at,user_id,entity_type,entity_id",
            ):
                for row in rows:
                    grouped[str(row["user_id"])].append(self._to_app_favorite(row))
        return grouped

    def exists(self, user, entity_type, entity_id):
        if not user:
            return False
        return self.client.select_one(
            self.table, user_id=user["_id"], entity_type=entity_type, entity_id=entity_id,
        ) is not None

    def types_for_id(self, user_id, entity_id):
        rows = self.client.select(
            self.table, user_id=str(user_id), entity_id=entity_id, columns="entity_type", limit=2,
        )
        return [row["entity_type"] for row in rows]

    def add_for_user(self, user_id, favorite):
        rows = self.client.upsert_many(
            self.table,
            [{
                "user_id": str(user_id),
                "entity_type": favorite["entityType"],
                "entity_id": favorite["entityId"],
                "name": favorite.get("name"),
                "image": favorite.get("image"),
                "artist": favorite.get("artist"),
            }],
            on_conflict="user_id,entity_type,entity_id",
            ignore_duplicates=True,
            returning=True,
        )
        return bool(rows)

    def remove_for_user(self, user_id, entity_type, entity_id):
        return bool(self.client.delete(
            self.table, user_id=str(user_id), entity_type=entity_type, entity_id=entity_id, returning=True,
        ))

    def _to_app_favorite(self, favorite):
        return {
            "entityType": favorite["entity_type"],
            "entityId": favorite["entity_id"],
            "name": favorite.get("name"),
            "image": favorite.get("image"),
            "artist": favorite.get("artist"),
        }
