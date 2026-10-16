import hashlib
import importlib
import os
import unittest
from unittest.mock import MagicMock, patch

os.environ.setdefault("JWT_SECRET_KEY", "test-jwt-secret")
os.environ.setdefault("SECRET_KEY", "test-secret")
os.environ.setdefault("SUPABASE_URL", "https://example.supabase.co")
os.environ.setdefault("SUPABASE_SERVICE_ROLE_KEY", "test-service-role-key")
os.environ.setdefault("CREATE_DB_INDEXES", "false")


class AuthSecurityTests(unittest.TestCase):
    def setUp(self):
        from src.utils.cache import TimedCache
        self.module = importlib.import_module("src.app")
        self.app = self.module.app
        self.app.config["TESTING"] = True
        self.store = TimedCache()
        self.users = MagicMock()
        self.user = {"_id": "user-1", "email": "me@example.com", "username": "Me"}
        self.users.find_basic_by_identity.return_value = self.user
        self.users.find_basic_by_id.return_value = self.user
        self.users.find_by_id.return_value = self.user
        self.oauth = MagicMock()
        self.oauth.get_authorize_url.side_effect = lambda state: f"https://accounts.spotify.com/authorize?state={state}"
        self.oauth.get_access_token.return_value = {"access_token": "a", "refresh_token": "r", "expires_at": 9999999999}
        self.patches = [
            patch.object(self.module, "users_repository", self.users),
            patch.object(self.module, "create_spotify_oauth", return_value=self.oauth),
            patch.dict(self.app.extensions, {"spotify_auth_codes": self.store, "cache": self.store}),
        ]
        for p in self.patches:
            p.start()
            self.addCleanup(p.stop)
        with self.app.app_context():
            self.token = self.module.create_session_token("user-1")
        self.client = self.app.test_client()

    def start(self):
        response = self.client.post('/auth/spotify/start', json={"return_url": "frontsb://login"},
                                    headers={"Authorization": f"Bearer {self.token}"})
        self.assertEqual(response.status_code, 200)
        payload = response.get_json()
        return payload, payload["authUrl"].split("state=")[1]

    def test_oauth_requires_songbox_session(self):
        self.assertEqual(self.client.post('/auth/spotify/start', json={}).status_code, 401)
        self.assertEqual(self.client.get('/auth/spotify?state=victim@example.com').status_code, 404)

    def test_callback_and_exchange_are_bound_to_user_and_one_time(self):
        payload, state = self.start()
        self.assertNotIn("me@example.com", payload["authUrl"])
        response = self.client.get('/callback', query_string={"code": "spotify-code", "state": state})
        self.assertEqual(response.status_code, 302)
        code = response.location.split('spotify_code=')[1]
        response = self.client.post('/auth/spotify/exchange', json={"code": code, "verifier": payload["exchangeVerifier"]})
        self.assertEqual(response.status_code, 200)
        self.users.update_by_id.assert_called_once()
        self.assertEqual(self.users.update_by_id.call_args.args[0], "user-1")
        self.assertEqual(self.client.get('/callback', query_string={"code": "x", "state": state}).status_code, 400)
        self.assertEqual(self.client.post('/auth/spotify/exchange', json={"code": code, "verifier": payload["exchangeVerifier"]}).status_code, 400)

    def test_intercepted_exchange_code_needs_client_verifier(self):
        with self.app.app_context():
            code = self.module.create_spotify_exchange_code("user-1", hashlib.sha256(b"correct").hexdigest())
        response = self.client.post('/auth/spotify/exchange', json={"code": code, "verifier": "wrong"})
        self.assertEqual(response.status_code, 400)

    def test_unknown_or_expired_state_cannot_update_account(self):
        self.assertEqual(self.client.get('/callback?code=x&state=unknown').status_code, 400)
        self.users.update_by_id.assert_not_called()

    def test_untrusted_return_url_is_rejected(self):
        response = self.client.post('/auth/spotify/start', json={"return_url": "https://evil.example"},
                                    headers={"Authorization": f"Bearer {self.token}"})
        self.assertEqual(response.status_code, 400)

    def test_expiring_store_consumes_value_once(self):
        self.store.set("key", {"x": 1})
        self.assertEqual(self.store.pop("key"), {"x": 1})
        self.assertIsNone(self.store.pop("key"))


if __name__ == '__main__':
    unittest.main()
