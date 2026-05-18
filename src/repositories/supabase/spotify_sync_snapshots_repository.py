from datetime import datetime, timezone


class SupabaseSpotifySyncSnapshotsRepository:
    table = "spotify_sync_snapshots"
    import_table = "spotify_import_batches"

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

    def fail(self, snapshot_id, error_message):
        return self.client.update(self.table, {"id": str(snapshot_id)}, {
            "status": "failed",
            "error_message": error_message,
            "finished_at": datetime.now(timezone.utc).isoformat(),
        })

    def create_import_batch(self, user_id, file_name, source_type):
        return self.client.insert_one(self.import_table, {
            "user_id": str(user_id),
            "file_name": file_name,
            "source_type": source_type,
            "status": "pending",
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

    def complete(self, batch_id, processed_items, summary=None):
        return self.client.update(self.table, {"id": str(batch_id)}, {
            "status": "completed",
            "processed_items": processed_items,
            "total_items": processed_items,
            "summary": summary or {},
            "completed_at": datetime.now(timezone.utc).isoformat(),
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
