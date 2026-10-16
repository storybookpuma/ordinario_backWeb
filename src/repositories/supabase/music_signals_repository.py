class SupabaseMusicSignalsRepository:
    table = "music_signals"

    def __init__(self, client):
        self.client = client

    def ensure_indexes(self):
        return None

    def create(self, user_id, source, signal_type, entity_type, entity_id=None, spotify_id=None, strength=1, metadata=None, import_batch_id=None, occurred_at=None):
        payload = {
            "user_id": str(user_id),
            "source": source,
            "signal_type": signal_type,
            "entity_type": entity_type,
            "entity_id": entity_id,
            "spotify_id": spotify_id,
            "strength": strength,
            "metadata": metadata or {},
            "import_batch_id": import_batch_id,
        }
        if occurred_at is not None:
            payload["occurred_at"] = occurred_at
        return self.client.insert_one(self.table, payload)

    def insert_many(self, payloads):
        return self.client.insert_many(self.table, payloads, returning=False)

    def stage_import(self, payloads):
        return self.client.insert_many("spotify_import_staging", payloads, returning=False)

    def upsert(self, user_id, source, signal_type, entity_type, entity_id=None, spotify_id=None, strength=1, metadata=None, import_batch_id=None, occurred_at=None):
        payload = {
            "user_id": str(user_id),
            "source": source,
            "signal_type": signal_type,
            "entity_type": entity_type,
            "entity_id": entity_id,
            "spotify_id": spotify_id,
            "strength": strength,
            "metadata": metadata or {},
            "import_batch_id": import_batch_id,
        }
        if occurred_at is not None:
            payload["occurred_at"] = occurred_at

        existing = self.client.select_one(
            self.table,
            user_id=str(user_id),
            source=source,
            signal_type=signal_type,
            entity_type=entity_type,
            entity_id=entity_id,
        )
        if existing:
            rows = self.client.update(self.table, {"id": existing["id"]}, payload)
            return rows[0] if rows else existing
        return self.client.insert_one(self.table, payload)

    def recent_for_user(self, user_id, limit=25):
        return self.client.select(self.table, user_id=str(user_id), order="occurred_at.desc", limit=limit)

    def recent_for_user_cursor(self, user_id, limit=25, cursor=None):
        filters = {"user_id": str(user_id)}
        if cursor:
            filters["occurred_at_lt"] = cursor
        return self.client.select(self.table, order="occurred_at.desc", limit=limit, **filters)

    def list_for_user(self, user_id, limit=10000, source=None, signal_type=None):
        filters = {"user_id": str(user_id)}
        if source:
            filters["source"] = source
        if signal_type:
            filters["signal_type"] = signal_type
        return self.client.select(self.table, order="occurred_at.desc", limit=limit, **filters)

    def delete_import_batch(self, user_id, batch_id):
        return self.client.delete_where("spotify_import_staging", {
            "user_id": str(user_id), "import_batch_id": str(batch_id), "source": "spotify_import",
        })
