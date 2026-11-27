import hashlib
import importlib
import os
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from werkzeug.security import generate_password_hash

from src.repositories.supabase.users_repository import SupabaseUsersRepository

os.environ.setdefault("JWT_SECRET_KEY", "test-jwt-secret")
os.environ.setdefault("SECRET_KEY", "test-secret")
os.environ.setdefault("SUPABASE_URL", "https://example.supabase.co")
os.environ.setdefault("SUPABASE_SERVICE_ROLE_KEY", "test-service-role-key")
os.environ.setdefault("CREATE_DB_INDEXES", "false")


class AuthSecurityTests(unittest.TestCase):
    def setUp(self):
        from src.utils.cache import TimedCache
        self.module = importlib.import_module("src.app")
        self.store = TimedCache()
        self.users = MagicMock()
        self.user = {"_id": "user-1", "email": "me@example.com", "username": "Me"}
        self.users.find_basic_by_identity.return_value = self.user
        self.users.find_basic_by_id.return_value = self.user
        self.users.find_by_id.return_value = self.user
        self.oauth = MagicMock()
        self.oauth.get_authorize_url.side_effect = lambda state: f"https://accounts.spotify.com/authorize?state={state}"
        self.oauth.get_access_token.return_value = {"access_token": "a", "refresh_token": "r", "expires_at": 9999999999}
        self.app = self.module.create_app({"TESTING": True}, repos=SimpleNamespace(users=self.users), cache=self.store)
        self.patches = [
            patch.object(self.module, "create_spotify_oauth", return_value=self.oauth),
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

    def test_invalid_session_uses_common_error_body(self):
        response = self.client.get("/me", headers={"Authorization": "Bearer malformed"})
        self.assertEqual(response.status_code, 401)
        self.assertEqual(response.json["code"], "session_invalid")
        self.assertEqual(response.json["request_id"], response.headers["X-Request-ID"])

    def test_restored_session_preserves_followers_and_following(self):
        password = "test-password"
        client = MagicMock()
        client.select_one.return_value = {
            "id": "user-1", "username": "Me", "email": "me@example.com",
            "password_hash": generate_password_hash(password),
        }
        client.select.side_effect = lambda _table, **filters: (
            [{"follower_id": "user-2"}] if "following_id" in filters else [{"following_id": "user-3"}]
        )
        self.app.extensions["repositories"].users = SupabaseUsersRepository(client)
        self.store.set("session_user:user-1", {**self.user, "following": ["user-3"], "followers": []})

        login = self.client.post("/login", json={"email": "me@example.com", "password": password})
        self.assertEqual(login.status_code, 200)
        headers = {"Authorization": f"Bearer {login.json['jwt']}"}
        restored = self.client.get("/me", headers=headers)

        self.assertEqual(restored.status_code, 200)
        self.assertEqual(restored.json["user"]["followers"], login.json["user"]["followers"])
        self.assertEqual(restored.json["user"]["followers"], ["user-2"])
        self.assertEqual(restored.json["user"]["following"], ["user-3"])
        self.assertEqual(self.store.get("session_user:user-1")["followers"], [])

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
