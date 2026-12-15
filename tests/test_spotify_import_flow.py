import importlib
import io
import json
import os
import tempfile
import unittest
import zipfile
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from src.repositories.supabase.music_signals_repository import SupabaseMusicSignalsRepository
from src.repositories.supabase.spotify_sync_snapshots_repository import (
    SupabaseSpotifyImportBatchesRepository,
)

os.environ.setdefault("JWT_SECRET_KEY", "test-jwt-secret")
os.environ.setdefault("SECRET_KEY", "test-secret")
os.environ.setdefault("SUPABASE_URL", "https://example.supabase.co")
os.environ.setdefault("SUPABASE_SERVICE_ROLE_KEY", "test-service-role-key")


def history_zip(entries):
    data = io.BytesIO()
    with zipfile.ZipFile(data, "w") as archive:
        for name, content in entries:
            archive.writestr(name, content)
    return data.getvalue()


def valid_play():
    return json.dumps([{
        "spotify_track_uri": "spotify:track:song-1",
        "master_metadata_track_name": "A Song",
        "ts": "2025-01-01T00:00:00Z",
        "ms_played": 1000,
    }]).encode()


class ImportServiceTests(unittest.TestCase):
    def setUp(self):
        self.repos = SimpleNamespace(
            music_signals=MagicMock(), music_entities=MagicMock(),
            spotify_import_batches=MagicMock(),
        )
        self.repos.spotify_import_batches.create.return_value = {"id": "batch-1"}

    def test_valid_replace_stages_each_chunk_and_publishes_once_through_rpc(self):
        from src.services import spotify_import

        transport = MagicMock()
        transport.insert_one.return_value = {"id": "batch-1"}
        self.repos.music_signals = SupabaseMusicSignalsRepository(transport)
        self.repos.spotify_import_batches = SupabaseSpotifyImportBatchesRepository(transport)
        published = ["existing-track"]
        staged = []

        def stage(table, rows, *, returning):
            self.assertEqual(table, "spotify_import_staging")
            self.assertIs(returning, False)
            self.assertEqual(published, ["existing-track"])
            self.assertTrue(all(row["user_id"] == "user-1" and row["import_batch_id"] == "batch-1" for row in rows))
            staged.extend(row["spotify_id"] for row in rows)

        def finalize(name, args):
            self.assertEqual(name, "finish_spotify_history_import")
            self.assertEqual(args["p_user_id"], "user-1")
            self.assertEqual(args["p_batch_id"], "batch-1")
            self.assertIs(args["p_replace"], True)
            self.assertEqual(args["p_processed"], 2)
            self.assertEqual(published, ["existing-track"])
            self.assertEqual(staged, ["song-1", "song-2"])
            published[:] = staged
            staged.clear()

        transport.insert_many.side_effect = stage
        transport.rpc.side_effect = finalize
        entries = json.loads(valid_play())
        entries += [{**entries[0], "spotify_track_uri": "spotify:track:song-2"}]
        with patch.object(spotify_import, "SIGNAL_CHUNK_SIZE", 1):
            result = spotify_import.import_spotify_history(
                self.repos, "user-1", filename="history.json", file_bytes=json.dumps(entries).encode(),
            )

        self.assertEqual(result["processed"], 2)
        self.assertEqual(published, ["song-1", "song-2"])
        self.assertEqual(staged, [])
        self.assertEqual(transport.insert_many.call_count, 2)
        transport.rpc.assert_called_once()
        transport.delete_where.assert_not_called()

    def test_bad_json_after_staging_keeps_previous_history(self):
        from src.services.spotify_import import import_spotify_history

        data = history_zip([
            ("Streaming_History_Audio_0.json", valid_play()),
            ("Streaming_History_Audio_1.json", "not JSON"),
        ])
        with self.assertRaises(ValueError):
            import_spotify_history(self.repos, "user-1", filename="history.zip", file_bytes=data)
        self.repos.spotify_import_batches.finish_import.assert_not_called()
        self.repos.music_signals.delete_import_batch.assert_called_once_with("user-1", "batch-1")
        self.repos.spotify_import_batches.fail.assert_called_once()

    def test_empty_replace_does_not_erase_previous_history(self):
        from src.services.spotify_import import import_spotify_history

        with self.assertRaisesRegex(ValueError, "historial anterior"):
            import_spotify_history(self.repos, "user-1", filename="history.json", file_bytes=b"[]")
        self.repos.spotify_import_batches.finish_import.assert_not_called()
        self.repos.music_signals.delete_import_batch.assert_called_once()

    def test_publication_timeout_does_not_delete_potentially_committed_history(self):
        from src.services.spotify_import import import_spotify_history

        self.repos.spotify_import_batches.finish_import.side_effect = RuntimeError("RPC unavailable")
        with self.assertRaisesRegex(RuntimeError, "RPC unavailable"):
            import_spotify_history(self.repos, "user-1", filename="history.json", file_bytes=valid_play())
        self.repos.music_signals.delete_import_batch.assert_not_called()
        self.repos.spotify_import_batches.fail.assert_not_called()

    def test_merge_does_not_replace_previous_history(self):
        from src.services.spotify_import import import_spotify_history

        import_spotify_history(self.repos, "user-1", filename="history.json", file_bytes=valid_play(), mode="merge")
        self.assertEqual(self.repos.spotify_import_batches.finish_import.call_args.kwargs, {"replace": False})

    def test_json_import_reads_in_chunks_from_file_object(self):
        from src.services.spotify_import import import_spotify_history

        class ChunkOnlyStream(io.BytesIO):
            def read(self, size=-1):
                if size < 0:
                    raise AssertionError("Reading the entire upload into memory is not allowed")
                return super().read(size)

        result = import_spotify_history(self.repos, "user-1", filename="history.json",
                                        file_bytes=ChunkOnlyStream(valid_play()))
        self.assertEqual(result["processed"], 1)

    def test_zip_import_streams_decompressed_entries(self):
        from src.services.spotify_import import import_spotify_history

        data = history_zip([("Streaming_History_Audio_0.json", valid_play())])
        result = import_spotify_history(self.repos, "user-1", filename="history.zip", file_bytes=io.BytesIO(data))
        self.assertEqual(result["processed"], 1)

    def test_bad_zip_preserves_old_history(self):
        from src.services.spotify_import import import_spotify_history

        with self.assertRaises(zipfile.BadZipFile):
            import_spotify_history(self.repos, "user-1", filename="history.zip", file_bytes=io.BytesIO(b"bad zip"))
        self.repos.spotify_import_batches.finish_import.assert_not_called()

    def test_invalid_mode_does_not_create_batch(self):
        from src.services.spotify_import import import_spotify_history

        with self.assertRaises(ValueError):
            import_spotify_history(self.repos, "user-1", filename="history.json", file_bytes=valid_play(), mode="unknown")
        self.repos.spotify_import_batches.create.assert_not_called()


class ImportStatusTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app_module = importlib.import_module("src.app")
        cls.app_module.app.config["TESTING"] = True

    def setUp(self):
        from src.utils.cache import TimedCache

        self.app = self.app_module.app
        self.old_personal = self.app.config["SPOTIFY_PERSONAL_FEATURES"]
        self.app.config["SPOTIFY_PERSONAL_FEATURES"] = True
        self.old_repos = self.app.extensions["repositories"]
        self.old_cache = self.app.extensions["cache"]
        self.old_storage = self.app.extensions["supabase"]
        self.old_redis_url = self.app.config.get("REDIS_URL")
        users = SimpleNamespace(find_basic_by_identity=lambda _: {"_id": "user-1", "plan": "plus"})
        self.app.extensions["repositories"] = SimpleNamespace(users=users)
        self.app.extensions["cache"] = TimedCache()
        self.storage = MagicMock()
        self.app.extensions["supabase"] = self.storage
        self.app.config["REDIS_URL"] = "redis://example"
        self.client = self.app.test_client()
        with self.app.app_context():
            token = self.app_module.create_access_token(identity="user-1")
        self.headers = {"Authorization": f"Bearer {token}"}

    def tearDown(self):
        self.app.config["SPOTIFY_PERSONAL_FEATURES"] = self.old_personal
        self.app.extensions["repositories"] = self.old_repos
        self.app.extensions["cache"] = self.old_cache
        self.app.extensions["supabase"] = self.old_storage
        self.app.config["REDIS_URL"] = self.old_redis_url

    def test_other_users_job_is_rejected_before_result_is_read(self):
        from src.blueprints import spotify_data

        job = MagicMock()
        job.func_name = "src.jobs.spotify_import.run_spotify_import_job"
        job.meta = {"user_id": "user-2"}
        with patch.object(spotify_data, "fetch_job", return_value=job):
            response = self.client.get("/spotify/import/status/job-1", headers=self.headers)
        self.assertEqual(response.status_code, 403)
        self.assertNotIn("result", response.get_json())

    def test_jobs_without_owner_or_wrong_type_are_not_exposed(self):
        from src.blueprints import spotify_data

        job = MagicMock()
        job.func_name = "src.jobs.spotify_sync.run_spotify_sync_job"
        job.meta = {"user_id": "user-1"}
        with patch.object(spotify_data, "fetch_job", return_value=job):
            self.assertEqual(self.client.get("/spotify/import/status/job-1", headers=self.headers).status_code, 404)
        job.func_name = "src.jobs.spotify_import.run_spotify_import_job"
        job.meta = {}
        with patch.object(spotify_data, "fetch_job", return_value=job):
            self.assertEqual(self.client.get("/spotify/import/status/job-1", headers=self.headers).status_code, 403)

    def test_own_finished_job_returns_result(self):
        from src.blueprints import spotify_data

        job = MagicMock()
        job.id = "job-1"
        job.func_name = "src.jobs.spotify_import.run_spotify_import_job"
        job.meta = {"user_id": "user-1"}
        job.is_finished = True
        job.result = {"processed": 10}
        with patch.object(spotify_data, "fetch_job", return_value=job):
            response = self.client.get("/spotify/import/status/job-1", headers=self.headers)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_json()["processed"], 10)

    def test_import_enqueue_attaches_owner_to_job(self):
        from src.blueprints import spotify_data

        with patch.object(spotify_data, "create_queue", return_value=MagicMock()) as create_queue, \
                patch.object(spotify_data, "enqueue_job", return_value=SimpleNamespace(id="job-1")) as enqueue:
            response = self.client.post(
                "/spotify/import", headers=self.headers,
                data={"file": (io.BytesIO(valid_play()), "history.json")},
                content_type="multipart/form-data",
            )
        self.assertEqual(response.status_code, 202)
        create_queue.assert_called_once_with("redis://example", name="spotify-imports")
        self.assertEqual(enqueue.call_args.kwargs["meta"], {"user_id": "user-1"})
        self.assertEqual(enqueue.call_args.args[5], "replace")
        self.assertTrue(enqueue.call_args.args[4].startswith("user-1/"))
        self.assertIsInstance(enqueue.call_args.args[4], str)
        self.assertEqual(self.storage.upload_storage_stream.call_args.args[-1], len(valid_play()))

    def test_unavailable_queue_does_not_import_on_web_in_production(self):
        from src.blueprints import spotify_data

        self.app.config["IS_PRODUCTION"] = True
        try:
            with patch.object(spotify_data, "create_queue", return_value=None):
                response = self.client.post(
                    "/spotify/import", headers=self.headers,
                    data={"file": (io.BytesIO(valid_play()), "history.json")},
                    content_type="multipart/form-data",
                )
            self.assertEqual(response.status_code, 503)
            self.storage.upload_storage_stream.assert_not_called()
        finally:
            self.app.config["IS_PRODUCTION"] = False

    def test_enqueue_failure_deletes_temp_file(self):
        from src.blueprints import spotify_data

        with patch.object(spotify_data, "create_queue", return_value=MagicMock()), \
                patch.object(spotify_data, "enqueue_job", side_effect=RuntimeError("queue error")):
            response = self.client.post(
                "/spotify/import", headers=self.headers,
                data={"file": (io.BytesIO(valid_play()), "history.json")},
                content_type="multipart/form-data",
            )
        self.assertEqual(response.status_code, 500)
        self.storage.delete_storage.assert_called_once()

    def test_worker_downloads_stream_and_cleans_up(self):
        from src.jobs.spotify_import import run_spotify_import_job
        from src.services import spotify_import as importer
        from src.services import taste_profile

        self.storage.download_storage_stream.return_value = tempfile.SpooledTemporaryFile(max_size=100)
        self.storage.download_storage_stream.return_value.write(valid_play())
        self.storage.download_storage_stream.return_value.seek(0)
        self.app.extensions["repositories"].users.find_basic_by_id = lambda _: {"_id": "user-1"}
        from src.utils.cache import mobile_home_cache_key
        cache = self.app.extensions["cache"]
        stale_key = mobile_home_cache_key("user-1")
        unrelated_key = mobile_home_cache_key("other")
        cache.set(stale_key, "stale")
        cache.set(unrelated_key, "retained")
        with patch.object(importer, "import_spotify_history", return_value={"processed": 1}) as process, \
                patch.object(taste_profile, "safe_recompute_taste_profile"):
            result = run_spotify_import_job("user-1", "history.json", "user-1/file", "replace")
        self.assertEqual(result["processed"], 1)
        self.assertIsNone(cache.get(stale_key))
        self.assertEqual(cache.get(unrelated_key), "retained")
        self.assertTrue(hasattr(process.call_args.kwargs["file_bytes"], "read"))
        self.storage.delete_storage.assert_called_once_with("spotify-imports", "user-1/file")


if __name__ == "__main__":
    unittest.main()
