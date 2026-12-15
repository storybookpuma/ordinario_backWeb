import importlib
import os
import unittest
import uuid
from unittest.mock import MagicMock, patch

from redis import Redis
from rq import Queue, SimpleWorker
from rq.job import Job
from spotipy.exceptions import SpotifyException

from src.utils.cache import TimedCache


class SpotifySyncPartialTests(unittest.TestCase):
    def setUp(self):
        self.app_module = importlib.import_module("src.app")
        self.spotify = importlib.import_module("src.blueprints.spotify_data")
        self.cache = TimedCache()
        self.repos = MagicMock()
        self.viewer = {"_id": "owner", "email": "owner@example.test", "spotify_access_token": "fake",
                       "last_spotify_sync_at": "2026-01-01T00:00:00+00:00"}
        self.repos.users.find_by_identity.return_value = self.viewer
        self.repos.users.find_by_id.return_value = self.viewer
        self.repos.spotify_sync_snapshots.create.return_value = {"id": "snapshot"}
        self.app = self.app_module.create_app(
            {"TESTING": True, "IS_PRODUCTION": False, "REDIS_URL": None}, repos=self.repos, cache=self.cache,
        )
        self.client = self.app.test_client()
        with self.app.app_context():
            self.headers = {"Authorization": f"Bearer {self.app_module.create_session_token('owner')}"}
        self.provider = MagicMock()
        for method in (
            "current_user", "current_user_top_tracks", "current_user_top_artists",
            "current_user_recently_played", "current_user_saved_tracks", "current_user_saved_albums",
            "current_user_followed_artists",
        ):
            getattr(self.provider, method).return_value = {}
        for target, return_value in (
            ("get_valid_spotify_token", "fixture"),
            ("safe_recompute_taste_profile", None),
        ):
            p = patch.object(self.spotify, target, return_value=return_value)
            p.start()
            self.addCleanup(p.stop)
        p = patch.object(self.spotify.spotipy, "Spotify", return_value=self.provider)
        self.client_factory = p.start()
        self.addCleanup(p.stop)

    def run_http_sync(self):
        return self.client.post("/spotify/sync?force=true", headers=self.headers)

    def test_429_after_durable_page_reports_partial_without_advancing_freshness(self):
        self.provider.current_user_saved_tracks.return_value = {
            "items": [{"track": {"id": "one"}}, {"track": {"id": "two"}}, {"track": {"id": "one"}}],
            "next": "fixture-next",
        }
        self.provider.next.side_effect = SpotifyException(429, -1, "internal provider fixture", headers={"Retry-After": "21"})
        result = self.run_http_sync()
        self.assertEqual(result.status_code, 200, result.json)
        self.assertEqual(result.json["syncStatus"], "partial")
        self.assertEqual(result.json["sections"]["saved_tracks"], {"status": "failed", "code": "spotify_rate_limited"})
        self.assertEqual(result.json["sections"]["saved_albums"], {"status": "skipped", "code": "spotify_rate_limited"})
        self.assertEqual(result.json["retryAfterSeconds"], 21)
        self.assertEqual(result.headers["Retry-After"], "21")
        self.assertEqual(result.json["lastSpotifySyncAt"], self.viewer["last_spotify_sync_at"])
        self.assertNotIn("internal provider fixture", result.get_data(as_text=True))
        self.repos.spotify_sync_snapshots.record_incomplete.assert_called_once_with(
            "snapshot", "partial", 4, "spotify_rate_limited",
        )
        self.repos.spotify_sync_snapshots.complete.assert_not_called()
        self.repos.users.update_by_id.assert_not_called()
        self.repos.music_entities.insert_discovered_entities.assert_called_once()
        batch = self.repos.music_entities.insert_discovered_entities.call_args.args[0]
        self.assertEqual({row["spotify_id"] for row in batch}, {"one", "two"})
        self.provider.current_user_saved_albums.assert_not_called()
        self.client_factory.assert_called_once_with(auth="fixture", requests_timeout=15, retries=0, status_retries=0)

        result = self.run_http_sync()
        self.assertEqual(result.status_code, 429)
        self.assertEqual(result.json["code"], "spotify_rate_limited")
        self.assertGreater(int(result.headers["Retry-After"]), 0)
        self.provider.current_user.assert_called_once()

    def test_complete_advances_freshness_not_hidden_profile_token_lookup(self):
        result = self.run_http_sync()
        self.assertEqual(result.status_code, 200, result.json)
        self.assertEqual(result.json["syncStatus"], "completed")
        self.assertNotEqual(result.json["lastSpotifySyncAt"], self.viewer["last_spotify_sync_at"])
        self.repos.users.update_by_id.assert_called_once_with(
            "owner", {"$set": {"last_spotify_sync_at": result.json["lastSpotifySyncAt"]}},
        )
        self.repos.spotify_sync_snapshots.complete.assert_called_once_with("snapshot", 1)

    def test_first_call_429_is_failed_and_zero_freshness(self):
        self.provider.current_user.side_effect = SpotifyException(429, -1, "provider internal")
        result = self.run_http_sync()
        self.assertEqual(result.status_code, 429, result.json)
        self.assertEqual(result.json["syncStatus"], "failed")
        self.assertEqual(result.headers["Retry-After"], "30")
        self.repos.spotify_sync_snapshots.record_incomplete.assert_called_once_with(
            "snapshot", "failed", 0, "spotify_rate_limited",
        )
        self.repos.users.update_by_id.assert_not_called()
        self.provider.current_user_top_tracks.assert_not_called()

    def test_page_budget_reports_incomplete_without_blocking_other_sections(self):
        self.provider.current_user_saved_tracks.return_value = {"items": [], "next": "fixture-next"}
        with patch.object(self.spotify, "SPOTIFY_SYNC_MAX_PAGES", 1):
            result = self.run_http_sync()
        self.assertEqual(result.status_code, 200)
        self.assertEqual(result.json["syncStatus"], "partial")
        self.assertEqual(result.json["sections"]["saved_tracks"], {"status": "partial", "code": "spotify_page_limit"})
        self.assertEqual(result.json["sections"]["saved_albums"], {"status": "completed"})
        self.provider.next.assert_not_called()
        self.repos.users.update_by_id.assert_not_called()

    @unittest.skipUnless(os.getenv("REDIS_TEST_URL"), "Set REDIS_TEST_URL for actual worker/status")
    def test_rq_worker_preserves_finished_envelope_but_reports_partial(self):
        redis = Redis.from_url(os.environ["REDIS_TEST_URL"])
        self.addCleanup(redis.close)
        queue = Queue(f"spotify-sync-partial-test-{uuid.uuid4().hex}", connection=redis)
        self.addCleanup(lambda: queue.delete(delete_jobs=True))
        self.viewer["_id"] = f"owner-{uuid.uuid4().hex}"
        self.addCleanup(lambda: redis.delete(self.spotify._sync_lock_key(self.viewer["_id"])))
        self.app.config["REDIS_URL"] = os.environ["REDIS_TEST_URL"]
        self.app.config["IS_PRODUCTION"] = True
        self.provider.current_user_saved_tracks.side_effect = SpotifyException(429, -1, "private", headers={"retry-after": "12"})
        with patch.object(self.spotify, "create_queue", return_value=queue), patch.object(self.app_module, "app", self.app):
            queued = self.run_http_sync()
            self.assertEqual(queued.status_code, 202, queued.json)
            job_id = queued.json["jobId"]
            self.addCleanup(lambda: Job.fetch(job_id, connection=redis).delete())
            SimpleWorker([queue], connection=redis).work(burst=True)
            response = self.client.get(f"/spotify/sync/status/{job_id}", headers=self.headers)
        self.assertEqual(response.status_code, 200, response.json)
        self.assertEqual(response.json["status"], "finished")
        self.assertEqual(response.json["result"]["syncStatus"], "partial")
        self.assertEqual(response.json["result"]["retryAfterSeconds"], 12)
        self.repos.users.update_by_id.assert_not_called()
