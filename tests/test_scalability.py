import importlib
import os
import io
import unittest
from unittest.mock import MagicMock, patch

from flask import Flask, g

os.environ.setdefault("JWT_SECRET_KEY", "test-jwt-secret")
os.environ.setdefault("SECRET_KEY", "test-secret")
os.environ.setdefault("SUPABASE_URL", "https://example.supabase.co")
os.environ.setdefault("SUPABASE_SERVICE_ROLE_KEY", "test-service-role-key")
os.environ.setdefault("CREATE_DB_INDEXES", "false")

from src.repositories.supabase.users_repository import SupabaseUsersRepository
from src.repositories.supabase_client import InstrumentedSupabaseSession, SupabaseRestClient
from src.utils.api import rate_limit
from src.utils.cache import create_cache, invalidate_user_session_caches


class ScalabilityTests(unittest.TestCase):
    def test_production_cache_fails_closed_at_startup(self):
        with patch("src.utils.cache.RedisCache", side_effect=ConnectionError("Redis down")):
            with self.assertRaises(RuntimeError):
                create_cache("redis://example", require_redis=True)

    def test_production_rate_limit_refuses_local_fallback(self):
        app = Flask(__name__)
        app.config["IS_PRODUCTION"] = True
        app.extensions["cache"] = MagicMock()
        app.extensions["cache"].increment.side_effect = ConnectionError("Redis down")

        @app.route("/")
        @rate_limit(2)
        def index():
            return "ok"

        with patch("src.utils.api.get_jwt_identity", return_value=None):
            response = app.test_client().get("/")
        self.assertEqual(response.status_code, 503)

    def test_production_jwt_check_fails_closed_without_redis(self):
        app_module = importlib.import_module("src.app")
        app = app_module.app
        original = app.extensions.get("cache")
        original_production = app.config["IS_PRODUCTION"]
        try:
            app.extensions["cache"] = None
            app.config["IS_PRODUCTION"] = True
            with self.assertRaises(RuntimeError):
                app_module.check_if_token_revoked({}, {"jti": "token-id"})
        finally:
            app.extensions["cache"] = original
            app.config["IS_PRODUCTION"] = original_production

    def test_session_invalidation_removes_email_and_id_keys(self):
        cache = MagicMock()
        invalidate_user_session_caches(cache, email="me@example.com", user_id="user-1")
        self.assertEqual({call.args[0] for call in cache.delete.call_args_list}, {
            "session_user:me@example.com", "basic_user:me@example.com",
            "session_user:user-1", "basic_user:user-1",
        })

    def test_social_counts_are_batched_for_many_profiles(self):
        client = MagicMock()
        client.select.return_value = [{"id": f"user-{i}", "username": f"user{i}"} for i in range(50)]
        client.rpc.return_value = [{"user_id": "user-1", "follower_count": 21, "following_count": 8}]
        profiles = SupabaseUsersRepository(client).search_profiles("user", limit=50)
        self.assertEqual(len(profiles), 50)
        self.assertEqual(profiles[1]["followerCount"], 21)
        self.assertEqual(profiles[1]["followingCount"], 8)
        client.select.assert_called_once()
        client.rpc.assert_called_once()

    def test_public_user_batch_excludes_spotify_tokens(self):
        client = MagicMock()
        client.select.return_value = [{"id": "user-2", "username": "Other", "spotify_refresh_token": "secret"}]
        users = SupabaseUsersRepository(client).find_many_by_ids(["user-2"])
        self.assertNotIn("spotify_refresh_token", users[0])
        self.assertEqual(client.select.call_args.kwargs["columns"], "id,username,profile_picture,plan")

    def test_profile_search_uses_batch_counts_in_response(self):
        app_module = importlib.import_module("src.app")
        users = MagicMock()
        users.search_profiles.return_value = [{
            "_id": "user-2", "username": "Other", "followers": [], "following": [],
            "followerCount": 42, "followingCount": 7,
        }]
        users.blocked_user_ids.return_value = set()
        with patch.object(app_module, "users_repository", users):
            profiles = app_module.search_profiles_payload("Other", 10, 0, {"_id": "user-1", "following": []})
        self.assertEqual(profiles[0]["counts"], {"followers": 42, "following": 7})

    def test_supabase_session_tracks_calls_in_request(self):
        app = Flask(__name__)
        session = InstrumentedSupabaseSession()
        with app.test_request_context("/"):
            with patch("requests.Session.request", return_value=MagicMock()):
                session.get("https://example.supabase.co/rest/v1/app_users")
                session.post("https://example.supabase.co/rest/v1/rpc/profile_social_counts")
            self.assertEqual(g.supabase_calls, 2)
            self.assertGreaterEqual(g.supabase_duration_ms, 0)

    def test_storage_download_is_spooled_and_size_limited(self):
        client = SupabaseRestClient("https://example.supabase.co", "service-key")
        response = MagicMock()
        response.__enter__.return_value = response
        response.iter_content.return_value = [b"a" * 600, b"b" * 600]
        client.session.get = MagicMock(return_value=response)
        with client.download_storage_stream("spotify-imports", "user-1/file", 1200) as stream:
            self.assertEqual(stream.read(), b"a" * 600 + b"b" * 600)
            self.assertIsInstance(stream, io.IOBase)

        with self.assertRaises(ValueError):
            client.download_storage_stream("spotify-imports", "user-1/file", 1000)

    def test_storage_upload_sends_stream_without_reading_it(self):
        client = SupabaseRestClient("https://example.supabase.co", "service-key")
        response = MagicMock()
        response.json.return_value = {"Key": "user-1/file"}
        client.session.post = MagicMock(return_value=response)
        upload = io.BytesIO(b"test")
        client.upload_storage_stream("spotify-imports", "user-1/file", upload, "application/json", 4)
        self.assertIs(client.session.post.call_args.kwargs["data"], upload)
        self.assertEqual(client.session.post.call_args.kwargs["headers"]["Content-Length"], "4")

    def test_void_rpc_accepts_empty_postgrest_response(self):
        client = SupabaseRestClient("https://example.supabase.co", "service-key")
        response = MagicMock()
        response.content = b""
        client.session.post = MagicMock(return_value=response)
        self.assertIsNone(client.rpc("finish_spotify_history_import", {"p_batch_id": "batch-1"}))


if __name__ == "__main__":
    unittest.main()
