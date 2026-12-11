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
