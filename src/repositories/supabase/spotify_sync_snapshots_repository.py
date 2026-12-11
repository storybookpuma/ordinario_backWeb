from datetime import datetime, timezone


class SupabaseSpotifySyncSnapshotsRepository:
    table = "spotify_sync_snapshots"

    def __init__(self, client):
        self.client = client

    def create(self, user_id, sync_type, status="running"):
        return self.client.insert_one(self.table, {
            "user_id": str(user_id),
            "sync_type": sync_type,
            "status": status,
            "started_at": datetime.now(timezone.utc).isoformat(),
        })

    def complete(self, snapshot_id, items_processed):
        return self.client.update(self.table, {"id": str(snapshot_id)}, {
            "status": "completed",
            "items_processed": items_processed,
            "finished_at": datetime.now(timezone.utc).isoformat(),
        })

    def record_incomplete(self, snapshot_id, status, items_processed, error_codes):
        if status not in ("partial", "failed"):
            raise ValueError("Invalid incomplete sync status")
        return self.client.update(self.table, {"id": str(snapshot_id)}, {
            "status": status,
            "items_processed": items_processed,
            "error_message": error_codes,
            "finished_at": datetime.now(timezone.utc).isoformat(),
        })

    def fail(self, snapshot_id, error_message):
        return self.client.update(self.table, {"id": str(snapshot_id)}, {
            "status": "failed",
            "error_message": error_message,
            "finished_at": datetime.now(timezone.utc).isoformat(),
        })


class SupabaseSpotifyImportBatchesRepository:
    table = "spotify_import_batches"

    def __init__(self, client):
        self.client = client

    def create(self, user_id, file_name, source_type):
        return self.client.insert_one(self.table, {
            "user_id": str(user_id),
            "file_name": file_name,
            "source_type": source_type,
            "status": "pending",
        })

    def mark_processing(self, batch_id):
        return self.client.update(self.table, {"id": str(batch_id)}, {"status": "processing"})

    def finish_import(self, user_id, batch_id, processed_items, summary, replace=False):
        # A single Postgres transaction publishes the new batch and replaces old signals.
        return self.client.rpc("finish_spotify_history_import", {
            "p_user_id": str(user_id),
            "p_batch_id": str(batch_id),
            "p_processed": processed_items,
            "p_summary": summary,
            "p_replace": replace,
        })

    def fail(self, batch_id, error_message):
        return self.client.update(self.table, {"id": str(batch_id)}, {
            "status": "failed",
            "error_message": error_message,
        })

    def latest_completed_for_user(self, user_id):
        rows = self.client.select(
            self.table,
            user_id=str(user_id),
            status="completed",
            order="completed_at.desc",
            limit=1,
        )
        return rows[0] if rows else None
