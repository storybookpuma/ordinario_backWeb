from datetime import datetime, timezone
from uuid import NAMESPACE_URL, uuid5

from ...utils.timestamp_cursor import timestamp_cursor_filters


class SupabaseMusicSignalsRepository:
    table = "music_signals"

    def __init__(self, client):
        self.client = client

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

    def stage_import(self, payloads):
        return self.client.insert_many("spotify_import_staging", payloads, returning=False)

    def _record_spotify_recent_play(self, payload):
        # One identity per occurrence, not per track. Older rows are retained
        # when they already represent this exact event.
        track_id = payload.get("spotify_id")
        value = payload.get("occurred_at")
        if not isinstance(value, str) or not track_id:
            return None
        try:
            timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if timestamp.tzinfo is None:
                return None
            timestamp = timestamp.astimezone(timezone.utc).isoformat()
        except (ValueError, OverflowError):
            return None
        identity = {
            "user_id": payload["user_id"],
            "source": "spotify_api",
            "signal_type": "recent_play",
            "entity_type": "song",
            "spotify_id": track_id,
            "occurred_at": timestamp,
        }
        existing = self.client.select_one(self.table, **identity)
        if existing:
            return existing

        # Even if two workers both miss the legacy row check, a deterministic
        # primary key ensures only one inserts this event.
        key = ":".join((payload["user_id"], track_id, timestamp))
        event_id = str(uuid5(NAMESPACE_URL, f"songbox:spotify-recent-play:{key}"))
        rows = self.client.upsert_many(
            self.table, [{**payload, **identity, "id": event_id}],
            on_conflict="id", returning=True, ignore_duplicates=True,
        )
        return rows[0] if rows else None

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

        if source == "spotify_api" and signal_type == "recent_play" and entity_type == "song":
            return self._record_spotify_recent_play(payload)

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

    def recent_for_user_cursor(self, user_id, limit=25, cursor=None):
        return self.client.select(
            self.table, user_id=str(user_id), order="occurred_at.desc,id.desc",
            limit=limit, raw_filters=timestamp_cursor_filters(cursor, "occurred_at"),
        )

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
