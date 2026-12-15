import importlib
import os
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from redis.exceptions import RedisError


class SpotifySyncQueueGuardrailTests(unittest.TestCase):
    def setUp(self):
        app_module = importlib.import_module("src.app")
        from src.utils.cache import TimedCache

        self.spotify = importlib.import_module("src.blueprints.spotify_data")
        self.repos = SimpleNamespace(users=MagicMock())
        self.repos.users.find_by_identity.return_value = {
            "_id": "listener", "spotify_access_token": "test-connection"
        }
        self.app = app_module.create_app({"TESTING": True}, repos=self.repos, cache=TimedCache())
        # Startup configuration remains local; simulate production request rules.
        self.app.config["IS_PRODUCTION"] = True
        self.client = self.app.test_client()
        with self.app.app_context():
            self.headers = {"Authorization": f"Bearer {app_module.create_access_token(identity='listener')}"}

    def test_production_never_refreshes_or_performs_inline_sync_when_queue_is_unavailable(self):
        with (
            patch.object(self.spotify, "get_valid_spotify_token") as token,
            patch.object(self.spotify, "perform_spotify_sync") as sync,
            patch.object(self.spotify, "_enqueue_spotify_sync", side_effect=[None, RedisError("synthetic")]),
        ):
            for _ in range(2):
                response = self.client.post("/spotify/sync?force=true", headers=self.headers)
                self.assertEqual(response.status_code, 503)
                self.assertEqual(response.get_json()["code"], "spotify_queue_unavailable")
        token.assert_not_called()
        sync.assert_not_called()

    def test_status_reads_only_owned_sync_jobs_and_never_returns_tracebacks(self):
        job = MagicMock(
            func_name="src.jobs.spotify_import.run_spotify_import_job", meta={"user_id": "listener"},
            id="local-job", created_at=None, started_at=None, ended_at=None, exc_info="synthetic internal diagnostic",
        )
        job.get_status.return_value = "failed"
        path = "/spotify/sync/status/local-job"
        with patch.object(self.spotify, "fetch_job", return_value=job):
            self.assertEqual(self.client.get(path, headers=self.headers).status_code, 404)
            job.func_name = self.spotify.SPOTIFY_SYNC_JOB
            job.meta = {"user_id": "other"}
            self.assertEqual(self.client.get(path, headers=self.headers).status_code, 403)
            job.get_status.assert_not_called()
            job.meta = {"user_id": "listener"}
            response = self.client.get(path, headers=self.headers)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_json()["status"], "failed")
        self.assertEqual(response.get_json()["code"], "spotify_sync_failed")
        self.assertNotIn("synthetic internal diagnostic", response.get_data(as_text=True))


    @unittest.skipUnless(os.getenv("REDIS_TEST_URL"), "requires dedicated local test Redis")
    def test_ten_simultaneous_sync_requests_share_one_owned_job(self):
        from redis import Redis
        from rq import Queue

        redis_url = os.environ["REDIS_TEST_URL"]
        connection = Redis.from_url(redis_url)
        queue = Queue(f"spotify-test-{uuid.uuid4().hex}", connection=connection)
        identity = f"listener-{uuid.uuid4().hex}"
        self.repos.users.find_by_identity.return_value = {
            "_id": identity, "spotify_access_token": "test-connection"
        }
        self.app.config["REDIS_URL"] = redis_url
        with self.app.app_context():
            app_module = importlib.import_module("src.app")
            headers = {"Authorization": f"Bearer {app_module.create_access_token(identity=identity)}"}

        def enqueue(_index):
            with self.app.test_client() as client:
                response = client.post("/spotify/sync?force=true", headers=headers)
                return response.status_code, response.get_json()

        try:
            with patch.object(self.spotify, "create_queue", return_value=queue):
                with ThreadPoolExecutor(max_workers=10) as workers:
                    responses = list(workers.map(enqueue, range(10)))
            self.assertEqual([code for code, _ in responses], [202] * 10)
            ids = {result["jobId"] for _, result in responses}
            self.assertEqual(len(ids), 1)
            self.assertEqual(queue.job_ids, list(ids))
            job = queue.fetch_job(ids.pop())
            self.assertEqual(job.meta, {"user_id": identity})
            self.assertEqual(job.args, (identity, True))
        finally:
            queue.empty()
            connection.delete(self.spotify._sync_lock_key(identity), queue.key)
            connection.srem(queue.redis_queues_keys, queue.key)
            connection.close()
