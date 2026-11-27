import importlib
import os
import unittest
from urllib.parse import parse_qs, urlsplit
from unittest.mock import MagicMock, patch

from src.utils.cache import TimedCache

os.environ.setdefault("JWT_SECRET_KEY", "test-jwt-secret")
os.environ.setdefault("SECRET_KEY", "test-secret")
os.environ.setdefault("SUPABASE_URL", "https://example.supabase.co")
os.environ.setdefault("SUPABASE_SERVICE_ROLE_KEY", "test-service-role-key")
os.environ.setdefault("CREATE_DB_INDEXES", "false")


class SpotifyLinkTests(unittest.TestCase):
    def setUp(self):
        app_module = importlib.import_module("src.app")
        self.repos = MagicMock()
        user = {"_id": "viewer", "email": "viewer@example.com"}
        self.repos.users.find_basic_by_identity.return_value = user
        self.repos.users.find_basic_by_id.return_value = user
        self.repos.users.update_by_id.return_value = [{"id": "viewer", "email": user["email"]}]
        self.app = app_module.create_app({"TESTING": True}, repos=self.repos, cache=TimedCache())
        self.client = self.app.test_client()
        with self.app.app_context():
            self.owner = {"Authorization": f"Bearer {app_module.create_session_token('viewer@example.com')}"}
            self.other = {"Authorization": f"Bearer {app_module.create_session_token('other')}"}
        self.oauth = MagicMock()
        self.oauth.get_authorize_url.side_effect = lambda state: f"https://accounts.spotify.com/authorize?state={state}"
        self.oauth.get_access_token.return_value = {"access_token": "access", "refresh_token": "refresh", "expires_at": 9999}
        patches = (
            patch.dict(os.environ, {"SPOTIFY_REDIRECT_URI": "http://127.0.0.1:5000/callback"}),
            patch("src.blueprints.spotify_link.create_spotify_oauth", return_value=self.oauth),
            patch("src.blueprints.spotify_link.encrypt_token", side_effect=lambda _app, value: f"encrypted-{value}"),
        )
        for mock in patches:
            mock.start()
            self.addCleanup(mock.stop)

    def status(self, attempt, headers=None):
        return self.client.post("/auth/spotify/link/status", json={"attemptId": attempt["attemptId"]}, headers=headers or self.owner)

    def start(self):
        response = self.client.post("/auth/spotify/link/start", headers=self.owner)
        self.assertEqual(response.status_code, 200)
        return response.json

    def test_local_authorization_links_only_to_the_active_songbox_account(self):
        self.assertEqual(self.client.post("/auth/spotify/link/start").status_code, 401)
        attempt = self.start()
        self.assertNotIn("authUrl", attempt)
        self.assertEqual(self.status(attempt).json, {"status": "pending"})
        self.assertEqual(self.status(attempt, self.other).status_code, 404)
        local = attempt["localBrowser"]
        self.assertEqual(self.client.get(local["url"], environ_overrides={"REMOTE_ADDR": "192.168.1.9"}).status_code, 404)
        self.assertEqual(self.client.get(local["url"]).status_code, 200)
        consent = self.client.post(local["url"], data={"code": local["code"]})
        self.assertEqual(consent.status_code, 303)
        self.assertEqual(self.client.post(local["url"], data={"code": local["code"]}).status_code, 400)
        state = parse_qs(urlsplit(consent.location).query)["state"][0]
        callback = self.client.get("/callback", query_string={"state": state, "code": "spotify-code"})
        self.assertEqual(callback.status_code, 200)
        self.oauth.get_access_token.assert_called_once_with("spotify-code", as_dict=True, check_cache=False)
        self.repos.users.update_by_id.assert_not_called()
        self.assertEqual(self.status(attempt, self.other).status_code, 404)
        cache = self.app.extensions["cache"]
        cache.set("premium_dashboard:viewer", "stale")
        cache.set("premium_dashboard:other", "retained")
        self.assertEqual(self.status(attempt).json, {"status": "connected"})
        self.assertIsNone(cache.get("premium_dashboard:viewer"))
        self.assertEqual(cache.get("premium_dashboard:other"), "retained")
        self.assertEqual(self.status(attempt).json, {"status": "connected"})
        self.repos.users.update_by_id.assert_called_once_with("viewer", {"$set": {
            "spotify_access_token": "encrypted-access", "spotify_refresh_token": "encrypted-refresh", "spotify_token_expires_at": 9999,
        }})

    def test_https_callback_reports_cancelled_without_updating_spotify(self):
        with patch.dict(os.environ, {"SPOTIFY_REDIRECT_URI": "https://songbox.example/callback"}):
            attempt = self.start()
        self.assertNotIn("localBrowser", attempt)
        state = parse_qs(urlsplit(attempt["authUrl"]).query)["state"][0]
        response = self.client.get("/callback", query_string={"state": state, "error": "access_denied"})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.status(attempt).json, {"status": "cancelled"})
        self.repos.users.update_by_id.assert_not_called()
