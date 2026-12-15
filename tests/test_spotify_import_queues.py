import importlib
import io
import operator
import os
import subprocess
import sys
import time
import unittest
import uuid
from pathlib import Path
from unittest.mock import MagicMock

from redis import Redis
from rq import Queue, SimpleWorker
from rq.job import Job

from src.jobs.spotify_import import run_spotify_import_job
from src.utils.cache import TimedCache
from src.utils.jobs import SPOTIFY_IMPORT_QUEUE, SPOTIFY_SHORT_QUEUE


def wait_for_fixture_release(key):
    # Invoked only by a synthetic RQ worker test against its own Redis database.
    client = Redis.from_url(os.environ["REDIS_TEST_URL"], socket_timeout=15)
    try:
        value = client.blpop(key, timeout=12)
        return value[1].decode() if value else "timed-out"
    finally:
        client.close()


@unittest.skipUnless(os.getenv("REDIS_TEST_URL"), "Set REDIS_TEST_URL to test isolated worker lanes")
class ImportQueueTests(unittest.TestCase):
    def setUp(self):
        self.redis_url = os.environ["REDIS_TEST_URL"]
        self.redis = Redis.from_url(self.redis_url)
        self.addCleanup(self.redis.close)

    def test_real_import_enqueue_targets_new_lane_and_status_reads_new_and_legacy_jobs(self):
        app_module = importlib.import_module("src.app")
        repos = MagicMock()
        repos.users.find_basic_by_identity.side_effect = lambda user_id: {"_id": user_id, "plan": "plus"}
        app = app_module.create_app({
            "TESTING": True, "REDIS_URL": self.redis_url, "IS_PRODUCTION": False,
        }, repos=repos, cache=TimedCache())
        storage = MagicMock()
        app.extensions["supabase"] = storage
        with app.app_context():
            owner = {"Authorization": f"Bearer {app_module.create_session_token('owner')}"}
            other = {"Authorization": f"Bearer {app_module.create_session_token('other')}"}
        client = app.test_client()
        old = Queue(SPOTIFY_SHORT_QUEUE, connection=self.redis).enqueue(
            run_spotify_import_job, "owner", "fixture.json", "owner/old", "replace",
            meta={"user_id": "owner"},
        )
        self.addCleanup(lambda: old.delete(remove_from_queue=True))
        response = client.post(
            "/spotify/import", data={"file": (io.BytesIO(b"[]"), "fixture.json")},
            content_type="multipart/form-data", headers=owner,
        )
        self.assertEqual(response.status_code, 202, response.json)
        job_id = response.json["jobId"]
        new = Job.fetch(job_id, connection=self.redis)
        self.addCleanup(lambda: new.delete(remove_from_queue=True))
        self.assertEqual(new.origin, SPOTIFY_IMPORT_QUEUE)
        self.assertEqual(new.func_name, old.func_name)
        self.assertEqual(new.timeout, 1800)
        storage.upload_storage_stream.assert_called_once()

        for job in (new, old):
            path = f"/spotify/import/status/{job.id}"
            self.assertEqual(client.get(path, headers=owner).json["status"], "queued")
            self.assertEqual(client.get(path, headers=other).status_code, 403)

    def test_short_worker_progresses_while_separate_import_worker_is_blocked(self):
        prefix = f"diary-queue-test-{uuid.uuid4().hex}"
        imports = Queue(f"{prefix}-imports", connection=self.redis)
        short = Queue(f"{prefix}-short", connection=self.redis)
        release_key = f"{prefix}-release"
        test_path = Path(__file__).resolve().parent
        long_job = imports.enqueue(wait_for_fixture_release, release_key, job_timeout=20)
        process = None
        try:
            rq = Path(sys.executable).with_name("rq")
            process = subprocess.Popen(
                [str(rq), "worker", "--burst", "--url", self.redis_url,
                 "--path", str(test_path), imports.name],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                env={**os.environ, "PYTHONPATH": os.pathsep.join((str(test_path), str(test_path.parent)))},
            )
            deadline = time.monotonic() + 7
            while not long_job.is_started and time.monotonic() < deadline:
                if process.poll() is not None:
                    self.fail(f"Import-lane worker exited before fixture: {process.communicate()[0]}")
                time.sleep(0.03)
            self.assertTrue(long_job.is_started, "import fixture never started")
            fast_job = short.enqueue(operator.add, 20, 22)
            SimpleWorker([short], connection=self.redis).work(burst=True)
            self.assertEqual(fast_job.return_value(refresh=True), 42)
            self.assertTrue(long_job.is_started, "short job must finish before import is released")
            self.redis.lpush(release_key, "released")
            self.assertEqual(process.wait(timeout=7), 0)
            self.assertEqual(long_job.return_value(refresh=True), "released")
        finally:
            if process and process.poll() is None:
                self.redis.lpush(release_key, "released")
                try:
                    process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            if process and process.stdout:
                process.stdout.close()
            self.redis.delete(release_key)
            long_job.delete(remove_from_queue=True)
            imports.delete(delete_jobs=True)
            short.delete(delete_jobs=True)
