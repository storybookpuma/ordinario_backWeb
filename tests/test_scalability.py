import importlib
import os
import io
import unittest
from unittest.mock import MagicMock, patch

from flask import Flask, g
from redis.exceptions import ConnectionError as RedisConnectionError

os.environ.setdefault("JWT_SECRET_KEY", "test-jwt-secret")
os.environ.setdefault("SECRET_KEY", "test-secret")
os.environ.setdefault("SUPABASE_URL", "https://example.supabase.co")
os.environ.setdefault("SUPABASE_SERVICE_ROLE_KEY", "test-service-role-key")

from src.repositories.supabase.users_repository import SupabaseUsersRepository
from src.repositories.supabase_client import InstrumentedSupabaseSession, SupabaseRestClient
from src.services import search
from src.utils.api import rate_limit
from src.utils.cache import TimedCache, create_cache, invalidate_user_session_caches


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
        with (
            app.app_context(),
            patch.dict(app.extensions, {"cache": None}),
            patch.dict(app.config, {"IS_PRODUCTION": True}),
        ):
            with self.assertRaises(RuntimeError):
                app_module.check_if_token_revoked({}, {"jti": "token-id"})

    def test_factory_isolates_cache_and_request_configuration(self):
        app_module = importlib.import_module("src.app")
        first_repos = MagicMock()
        first_repos.users.client.select.return_value = []
        second_repos = MagicMock()
        second_repos.users.client.select.side_effect = RuntimeError("Database down")
        config = {"TESTING": True, "IS_PRODUCTION": False, "REDIS_URL": None}
        first = app_module.create_app(config, repos=first_repos)
        second = app_module.create_app(config, repos=second_repos)
        first.extensions["cache"].set("isolated", True)

        self.assertIsNone(second.extensions["cache"].get("isolated"))
        self.assertEqual(first.test_client().get("/readyz").status_code, 200)
        self.assertEqual(second.test_client().get("/readyz").status_code, 503)

    def test_local_readiness_reports_configured_redis_failure(self):
        app_module = importlib.import_module("src.app")
        app = app_module.app
        cache = MagicMock()
        cache.client.ping.side_effect = RedisConnectionError("Redis down")
        with (
            patch.dict(app.config, {"IS_PRODUCTION": False, "REDIS_URL": "redis://local"}),
            patch.dict(app.extensions, {"cache": cache}),
            patch.dict(app.extensions, {"repositories": MagicMock()}),
        ):
            response = app.test_client().get("/readyz")

        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.json["dependencies"], {"database": "ok", "redis": "unavailable"})
        self.assertEqual(response.json["code"], "not_ready")

    def test_rating_write_stays_successful_when_cache_invalidation_fails(self):
        app_module = importlib.import_module("src.app")
        app = app_module.app
        repos = MagicMock()
        repos.users.find_basic_by_identity.return_value = {"_id": "user-1"}
        repos.ratings.find_user_rating.return_value = None
        repos.ratings.summarize_entity.return_value = {
            "averageRating": 7.0, "ratingCount": 1, "ratingDistribution": {"7": 1},
        }
        cache = MagicMock()
        cache.get.return_value = None
        cache.increment.return_value = 1
        cache.delete.side_effect = RedisConnectionError("Redis down")
        with app.app_context():
            token = app_module.create_session_token("user-1")
        with patch.dict(app.extensions, {"cache": cache, "repositories": repos}):
            response = app.test_client().post(
                "/rate_entity",
                json={"entityType": "song", "entityId": "song-1", "rating": 7},
                headers={"Authorization": f"Bearer {token}"},
            )

        self.assertEqual(response.status_code, 201)
        self.assertEqual(response.json["ratingDistribution"], {"7": 1})
        repos.ratings.create.assert_called_once()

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
        users = MagicMock()
        users.search_profiles.return_value = [{
            "_id": "user-2", "username": "Other", "followers": [], "following": [],
            "followerCount": 42, "followingCount": 7,
        }]
        users.blocked_user_ids.return_value = set()
        profiles = search.search_profiles(users, TimedCache(), "Other", 10, 0, {"_id": "user-1", "following": []})
        self.assertEqual(profiles[0]["counts"], {"followers": 42, "following": 7})

    def test_profile_search_reuses_candidates_and_checks_viewer_relationships(self):
        app_module = importlib.import_module("src.app")
        repos = MagicMock()
        repos.users.find_session_by_identity.side_effect = lambda user_id: {
            "_id": user_id,
            "following": ["target"] if user_id == "alice" else [],
        }
        repos.users.search_profiles.return_value = [{"_id": "target", "username": "Target"}]
        repos.users.blocked_user_ids.side_effect = [set(), set(), {"target"}]
        app = app_module.create_app({"TESTING": True, "REDIS_URL": None}, repos=repos)
        client = app.test_client()

        with app.app_context():
            alice = {"Authorization": f"Bearer {app_module.create_session_token('alice')}"}
            bob = {"Authorization": f"Bearer {app_module.create_session_token('bob')}"}

        route = "/search?type=profile&q=target"
        first = client.get(route, headers=alice)
        self.assertTrue(first.json["results"][0]["isFollowing"])
        self.assertTrue(first.cache_control.private)
        self.assertTrue(first.cache_control.no_store)
        self.assertFalse(client.get(route, headers=bob).json["results"][0]["isFollowing"])
        self.assertEqual(client.get(route, headers=alice).json["results"], [])
        repos.users.search_profiles.assert_called_once_with("target", 10, 0)

    def test_music_search_caches_spotify_fallback_per_account(self):
        app_module = importlib.import_module("src.app")
        repos = MagicMock()
        repos.users.find_basic_by_identity.side_effect = lambda user_id: {"_id": user_id}
        repos.music_entities.search.return_value = []
        app = app_module.create_app({"TESTING": True, "REDIS_URL": None}, repos=repos)
        client = app.test_client()

        with app.app_context():
            alice = {"Authorization": f"Bearer {app_module.create_session_token('alice')}"}
            bob = {"Authorization": f"Bearer {app_module.create_session_token('bob')}"}

        with (
            patch.object(search, "get_valid_spotify_token", side_effect=lambda user_id, _users: user_id),
            patch.object(search, "spotify_search_results", side_effect=lambda _kind, _query, _limit, token, **_kwargs: [
                {"id": token, "name": "Track name"},
            ]) as spotify,
        ):
            route = "/search?type=song&q=track"
            self.assertEqual(client.get(route, headers=alice).json["results"][0]["id"], "alice")
            self.assertEqual(client.get(route, headers=bob).json["results"][0]["id"], "bob")
            self.assertEqual(client.get(route, headers=alice).json["results"][0]["id"], "alice")
            self.assertEqual(spotify.call_count, 2)
            repos.users.find_session_by_identity.assert_not_called()

        repos.music_entities.search.return_value = [{"spotify_id": "catalog", "name": "Catalog track"}]
        with patch.object(search, "spotify_search_results") as spotify:
            route = "/search?type=song&q=catalog&limit=1"
            self.assertEqual(client.get(route, headers=alice).json["results"][0]["id"], "catalog")
            self.assertEqual(client.get(route, headers=bob).json["results"][0]["id"], "catalog")
            self.assertEqual(repos.music_entities.search.call_count, 2)
            spotify.assert_not_called()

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
