import importlib
import unittest
from unittest.mock import MagicMock, patch

from src.spotify_integration import get_valid_spotify_token
from src.utils.cache import TimedCache


class SpotifyPublicReleaseTests(unittest.TestCase):
    def setUp(self):
        self.module = importlib.import_module("src.app")
        self.repos = MagicMock()
        self.app = self.module.create_app(
            {"TESTING": True, "REDIS_URL": None, "IS_PRODUCTION": False,
             "SPOTIFY_PERSONAL_FEATURES": "false"},
            repos=self.repos, cache=TimedCache(),
        )
        self.client = self.app.test_client()

    def test_all_personal_routes_stop_before_auth_or_io(self):
        paths = [
            ("POST", "/auth/spotify/start"), ("GET", "/callback"),
            ("POST", "/auth/spotify/exchange"),
            ("POST", "/auth/spotify/link/start"),
            ("POST", "/auth/spotify/link/status"),
            ("GET", "/spotify/currently_playing"), ("POST", "/spotify/sync"),
            ("GET", "/spotify/sync/status/example"), ("POST", "/spotify/import"),
            ("GET", "/spotify/import/status/example"), ("GET", "/premium/listening-dashboard"),
            ("GET", "/premium/taste-profile"), ("POST", "/premium/taste-profile/recompute"),
            ("GET", "/taste/wall"), ("GET", "/mobile/premium/insights"),
        ]
        for method, path in paths:
            with self.subTest(path=path):
                result = self.client.open(path, method=method)
                self.assertEqual(result.status_code, 403, result.json)
                self.assertEqual(result.json["code"], "spotify_personal_features_disabled")
        self.assertFalse(self.repos.mock_calls)

    def test_catalog_recap_and_unlink_are_not_disabled(self):
        for method, path in [("GET", "/search?type=album&q=demo"), ("GET", "/mobile/home"),
                             ("GET", "/wrapped/monthly"), ("POST", "/unlink_spotify")]:
            with self.subTest(path=path):
                self.assertEqual(self.client.open(path, method=method).status_code, 401)

    def test_existing_personal_token_is_not_read(self):
        with self.app.app_context():
            self.assertIsNone(get_valid_spotify_token("fixture", self.repos.users))
        self.repos.users.find_basic_by_identity.assert_not_called()

    def test_queued_import_deletes_staging_without_downloading(self):
        from src.jobs.spotify_import import run_spotify_import_job
        self.app.extensions["supabase"] = storage = MagicMock()
        with patch.object(self.module, "app", self.app):
            result = run_spotify_import_job("fixture", "sample.json", "staging/fixture.json")
        self.assertTrue(result["skipped"])
        storage.download_storage_stream.assert_not_called()
        storage.delete_storage.assert_called_once_with(self.app.config["SPOTIFY_IMPORT_BUCKET"], "staging/fixture.json")


class PrivacyControlsTests(unittest.TestCase):
    def setUp(self):
        self.module = importlib.import_module("src.app")
        self.repos = MagicMock()
        self.cache = TimedCache()
        self.app = self.module.create_app(
            {"TESTING": False, "IS_PRODUCTION": False, "SPOTIFY_PERSONAL_FEATURES": True,
             "REDIS_URL": None}, repos=self.repos, cache=self.cache)
        self.client = self.app.test_client()
        self.user = {"_id": "owner", "email": "fixture@example.invalid",
                     "spotify_access_token": "private", "last_spotify_sync_at": "yesterday"}
        self.repos.users.find_by_identity.return_value = self.user
        self.repos.users.find_session_by_identity.return_value = self.user
        with self.app.app_context():
            token = self.module.create_access_token(identity="owner")
        self.auth = {"Authorization": "Bearer " + token}

    def test_personal_flag_alone_cannot_enable_profiling(self):
        from src.jobs.spotify_sync import run_spotify_sync_job
        from src.services.taste_profile import recompute_taste_profile
        self.assertEqual(self.client.post("/spotify/sync", headers=self.auth).status_code, 403)
        with self.app.app_context():
            self.assertIsNone(recompute_taste_profile(self.repos, self.user))
        with patch.object(self.module, "app", self.app):
            self.assertTrue(run_spotify_sync_job("owner")["skipped"])
        self.repos.taste_profiles.upsert_for_user.assert_not_called()

    def test_session_never_caches_tokens_but_can_offer_unlink(self):
        self.repos.users.list_follower_ids.return_value = []
        result = self.client.get("/me", headers=self.auth)
        self.assertTrue(result.json["user"]["spotify_connected"])
        cached = self.cache.get("session_user:owner")
        self.assertNotIn("spotify_access_token", cached)
        self.assertNotIn("last_spotify_sync_at", cached)

    def test_each_scope_uses_only_authenticated_owner(self):
        for method, path, imports in [("POST", "/unlink_spotify", False), ("DELETE", "/spotify/imports", True)]:
            self.assertEqual(self.client.open(path, method=method).status_code, 401)
            self.cache.set("badges:owner", ["old"])
            result = self.client.open(path, method=method, headers=self.auth, json={"user_id": "another"})
            self.assertEqual(result.status_code, 200)
            self.repos.users.clear_spotify_data.assert_called_with("owner", imports_only=imports)
            self.assertIsNone(self.cache.get("badges:owner"))
            self.assertNotIn("private", result.get_data(as_text=True))

    def test_missing_migration_does_not_report_success(self):
        self.repos.users.clear_spotify_data.side_effect = RuntimeError("fixture")
        result = self.client.post("/unlink_spotify", headers=self.auth)
        self.assertEqual(result.status_code, 503)
        self.assertEqual(result.json["code"], "spotify_cleanup_failed")
