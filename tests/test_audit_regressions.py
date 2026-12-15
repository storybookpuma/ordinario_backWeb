import importlib
import io
import time
import unittest
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

from redis.exceptions import RedisError
from requests import Timeout
from spotipy.exceptions import SpotifyException

from src.repositories.supabase_client import SupabaseRestClient
from src.services import search
from src.utils.cache import MOBILE_CACHE_VERSION, TimedCache, mobile_home_cache_key


def spotify_keys(user_id, email):
    return (
        f"session_user:{user_id}", f"basic_user:{user_id}",
        f"session_user:{email}", f"basic_user:{email}",
        mobile_home_cache_key(user_id), f"mobile:profile:{MOBILE_CACHE_VERSION}:{user_id}",
        f"premium_dashboard:{user_id}", f"premium_taste_profile:{user_id}",
        f"mobile:premium:{MOBILE_CACHE_VERSION}:{user_id}:insights", f"taste_wall:{user_id}:page",
    )


class AuditRouteTests(unittest.TestCase):
    def setUp(self):
        self.app_module = importlib.import_module("src.app")
        self.repos = MagicMock()
        self.cache = TimedCache()
        self.user = {"_id": "alice", "email": "alice@example.test", "username": "Alice", "plan": "plus"}
        self.repos.users.find_by_id.return_value = self.user
        self.repos.users.find_basic_by_identity.return_value = self.user
        self.repos.users.find_by_identity.return_value = self.user
        self.repos.users.find_session_by_identity.return_value = self.user
        self.app = self.app_module.create_app(
            {"TESTING": True, "REDIS_URL": None, "IS_PRODUCTION": False}, repos=self.repos, cache=self.cache,
        )
        with self.app.app_context():
            self.headers = {"Authorization": f"Bearer {self.app_module.create_session_token('alice')}"}
        self.client = self.app.test_client()

    def test_profile_upload_and_account_cleanup_use_the_same_configured_bucket(self):
        from src.blueprints.account_deletion import finish_cleanup

        storage = MagicMock()
        storage.public_storage_url.side_effect = lambda bucket, key: f"https://example.invalid/public/{bucket}/{key}"
        storage.list_storage.return_value = []
        self.app.extensions["supabase"] = storage
        self.app.config["SUPABASE_BUCKET_PROFILE_PICTURES"] = "test-avatars"
        response = self.client.post(
            "/update_profile_picture", headers=self.headers,
            data={"profile_picture": (io.BytesIO(b"\x89PNG\r\n\x1a\n"), "test.png")},
        )
        self.assertEqual(response.status_code, 200)
        bucket, key = storage.upload_storage.call_args.args[:2]
        self.assertEqual(bucket, "test-avatars")
        with self.app.app_context():
            finish_cleanup(storage, {"user_id": "alice", "avatar": response.json["profile_picture"]})
        storage.delete_storage.assert_called_once_with(bucket, key)

    def test_artist_fallback_limit_does_not_change_shared_cache_or_refetch_spotify(self):
        row = {"name": "Local artist", "image": "cover"}
        self.repos.ratings.summarize_entity.return_value = {}
        self.repos.ratings.find_user_rating.return_value = None
        self.repos.favorites.exists.return_value = False
        self.repos.comments.count_for_entity.return_value = 0
        self.repos.music_entities.client.select.return_value = [
            {"entity_type": "album", "spotify_id": f"album-{n}", "name": f"Album {n}", "image": "cover"}
            for n in range(50)
        ]
        preview = {"albums": [], "singles": [], "albumCount": 0, "singleCount": 0, "source": "empty"}
        with (
            patch("src.blueprints.mobile.entities.resolve_music_entity", return_value=row),
            patch("src.blueprints.mobile.entities.artist_release_preview", return_value=preview),
            patch("src.blueprints.mobile.entities.get_valid_spotify_token", return_value="fake") as token,
        ):
            base = "/mobile/entity/artist/one"
            for query, expected in (("?albumLimit=0", 0), ("?albumLimit=2", 2), ("", 24), ("?albumLimit=80", 50), ("?albumLimit=1", 1)):
                response = self.client.get(base + query, headers=self.headers)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(len(response.json["albums"]), expected)
                self.assertEqual(response.json["albumCount"], expected)
                self.assertNotIn("_albumLimitApplies", response.json)
            token.assert_called_once()
            self.assertEqual(self.repos.music_entities.client.select.call_args.kwargs["limit"], 50)
            self.repos.music_entities.client.select.assert_called_once()

    def test_search_provider_failure_keeps_local_results_and_does_not_poison_cache(self):
        self.repos.music_entities.search.return_value = [{"spotify_id": "local", "name": "Local track"}]
        with (
            patch.object(search, "get_valid_spotify_token", return_value="fake"),
            patch.object(search, "spotify_search_results", side_effect=[Timeout(), [{"id": "next", "name": "Next track"}]]) as provider,
        ):
            route = "/search?type=song&q=track&limit=3&offset=6"
            result = self.client.get(route, headers=self.headers)
            self.assertEqual(result.status_code, 200)
            self.assertEqual([row["id"] for row in result.json["tracks"]], ["local"])
            self.assertEqual(result.json["source"], "read_model")
            result = self.client.get(route, headers=self.headers)
            self.assertEqual({row["id"] for row in result.json["results"]}, {"local", "next"})
            self.assertEqual(result.json["source"], "hybrid")
            self.assertEqual([call.kwargs["offset"] for call in provider.call_args_list], [6, 6])
            self.repos.music_entities.search.assert_called_with("song", "track", limit=3, offset=6)
            self.repos.music_entities.insert_discovered_entities.assert_not_called()
            self.repos.music_entities.upsert_many.assert_not_called()

    def test_empty_catalog_timeout_or_429_is_retryable_and_no_match_stays_empty(self):
        self.repos.music_entities.search.return_value = []
        route = "/search?type=album&q=new"
        with (
            patch.object(search, "get_valid_spotify_token", return_value=None),
            patch.object(search, "get_spotify_app_token", return_value="app-token"),
            patch.object(search, "spotify_search_results", side_effect=[
                Timeout(), SpotifyException(429, -1, "rate limited"), [],
            ]) as provider,
        ):
            for _ in range(2):
                error = self.client.get(route, headers=self.headers)
                self.assertEqual(error.status_code, 503)
                self.assertEqual(error.json["code"], "catalog_unavailable")
            empty = self.client.get(route, headers=self.headers)
            self.assertEqual(empty.status_code, 200)
            self.assertEqual(empty.json["results"], [])
            self.client.get(route, headers=self.headers)
            self.assertEqual(provider.call_count, 3)
            self.assertEqual(provider.call_args.args[-1], "app-token")

    def test_missing_application_token_does_not_look_like_no_matches(self):
        self.repos.music_entities.search.return_value = []
        with (
            patch.object(search, "get_valid_spotify_token", return_value=None),
            patch.object(search, "get_spotify_app_token", return_value=None),
            patch.object(search, "spotify_search_results") as provider,
        ):
            response = self.client.get("/search?type=artist&q=new", headers=self.headers)
        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.json["code"], "catalog_unavailable")
        provider.assert_not_called()

    def test_catalog_detail_retries_after_429_then_caches_complete_response(self):
        self.repos.ratings.summarize_entity.return_value = {}
        self.repos.ratings.find_user_rating.return_value = None
        self.repos.ratings.song_ratings_for_user.return_value = {}
        self.repos.favorites.exists.return_value = False
        self.repos.comments.count_for_entity.return_value = 0
        self.repos.music_entities.find.return_value = None
        self.repos.music_entities.upsert.side_effect = lambda kind, identifier, name, **fields: {
            "entity_type": kind, "spotify_id": identifier, "name": name, **fields
        }
        provider = MagicMock()
        provider.album.side_effect = [
            SpotifyException(429, -1, "rate limited"),
            {"name": "Recovered Album", "artists": [{"id": "demo", "name": "Demo Artist"}],
             "images": [{"url": "https://example.test/cover"}], "total_tracks": 1,
             "tracks": {"items": [{"id": "track-1", "name": "Demo track"}]}},
        ]
        route = "/mobile/entity/album/one"
        with (
            patch("src.blueprints.mobile.entities.get_valid_spotify_token", return_value=None),
            patch("src.blueprints.mobile.entities.get_spotify_app_token", return_value="app-token"),
            patch("src.services.music_catalog.spotipy.Spotify", return_value=provider),
        ):
            error = self.client.get(route, headers=self.headers)
            self.assertEqual(error.status_code, 503)
            self.assertEqual(error.json["code"], "catalog_entity_unavailable")
            self.assertEqual(error.headers["Retry-After"], "15")
            self.assertEqual(self.client.get(route, headers=self.headers).status_code, 503)
            provider.album.assert_called_once()
            with patch("src.utils.cache.time") as clock:
                clock.time.return_value = time.time() + 16
                for _ in range(2):
                    response = self.client.get(route, headers=self.headers)
                    self.assertEqual(response.status_code, 200)
                    self.assertEqual(response.json["album"]["name"], "Recovered Album")
            self.assertEqual(provider.album.call_count, 2)

    def test_market_unavailable_track_keeps_detail_and_review_count_per_market(self):
        from src.utils.cache import (
            invalidate_mobile_entity_public_cache,
            mobile_entity_public_cache_key,
        )

        self.repos.ratings.summarize_entity.return_value = {}
        self.repos.ratings.find_user_rating.return_value = None
        self.repos.favorites.exists.return_value = False
        self.repos.comments.count_for_entity.return_value = 2
        self.repos.music_entities.find.return_value = None
        fixture = {"name": "Fixture track", "artists": [{"name": "Fixture Artist"}],
                   "album": {"images": [{"url": "https://example.test/art"}]}}
        provider = MagicMock()

        def fetch_track(identifier, market=None):
            self.assertEqual(identifier, "demo")
            if market == "JP":
                raise SpotifyException(404, -1, "market unavailable")
            return {**fixture, "is_playable": True}

        provider.track.side_effect = fetch_track
        with (
            patch("src.blueprints.mobile.entities.get_spotify_app_token", return_value="app-token"),
            patch("src.services.music_catalog.spotipy.Spotify", return_value=provider),
        ):
            for market, available in (("mx", True), ("JP", False), ("MX", True)):
                response = self.client.get("/mobile/entity/song/demo", headers={
                    **self.headers, "X-Catalog-Market": market,
                })
                self.assertEqual(response.status_code, 200)
                self.assertIs(response.json["song"]["playbackAvailable"], available)
                self.assertEqual(response.json["song"]["commentCount"], 2)
                self.assertEqual(response.json["song"]["id"], "demo")
            self.assertEqual([c.kwargs.get("market") for c in provider.track.call_args_list], ["MX", "JP", None])
        invalidate_mobile_entity_public_cache(self.cache, "song", "demo")
        self.assertIsNone(self.cache.get(mobile_entity_public_cache_key("song", "demo", "MX")))
        self.assertIsNone(self.cache.get(mobile_entity_public_cache_key("song", "demo", "JP")))

    def test_known_partial_album_remains_visible_and_is_not_cached(self):
        self.repos.ratings.summarize_entity.return_value = {}
        self.repos.ratings.find_user_rating.return_value = None
        self.repos.ratings.song_ratings_for_user.return_value = {}
        self.repos.favorites.exists.return_value = False
        self.repos.comments.count_for_entity.return_value = 0
        row = {"name": "Known Album", "image": "cover", "artist": "Demo Artist",
               "metadata": {"total_tracks": 1, "tracks": []}}
        complete = {**row, "metadata": {"total_tracks": 1, "tracks": [{"id": "track-1"}]}}
        with (
            patch("src.blueprints.mobile.entities.resolve_music_entity", return_value=row),
            patch("src.blueprints.mobile.entities.ensure_album_tracks", side_effect=[row, complete]) as enrich,
            patch("src.blueprints.mobile.entities.get_valid_spotify_token", return_value=None),
            patch("src.blueprints.mobile.entities.get_spotify_app_token", return_value="app-token"),
        ):
            for expected in ([], [{"id": "track-1"}], [{"id": "track-1"}]):
                response = self.client.get("/mobile/entity/album/one", headers=self.headers)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json["album"]["tracks"], expected)
            self.assertEqual(enrich.call_count, 2)

    def test_spotify_search_keeps_legal_provider_limit_and_advances_offset(self):
        provider = MagicMock()
        provider.search.side_effect = [
            {"artists": {"items": [{"id": str(i), "name": str(i)} for i in range(10)], "next": "more"}},
            {"artists": {"items": [{"id": "b", "name": "B"}, {"id": "c", "name": "C"}], "next": None}},
        ]
        with patch.object(search.spotipy, "Spotify", return_value=provider):
            result = search.spotify_search_results("artist", "name", 12, "fake", offset=20)
        self.assertEqual(len(result), 12)
        self.assertEqual([(call.kwargs["limit"], call.kwargs["offset"]) for call in provider.search.call_args_list], [(10, 20), (2, 30)])

    def test_batch_review_lookup_preserves_order_and_missing_users(self):
        self.repos.reviews.list_for_entity.return_value = [
            {"id": f"r{i}", "user_id": "author" if i % 2 else "missing", "reviewText": str(i)}
            for i in range(100)
        ]
        self.repos.users.find_many_by_ids.return_value = [{"id": "author", "username": "Writer", "profile_picture": "image"}]
        response = self.client.get("/reviews?entityType=song&entityId=one&limit=100", headers=self.headers)
        self.assertEqual(response.status_code, 200)
        reviews = response.json["reviews"]
        self.assertEqual([review["id"] for review in reviews], [f"r{i}" for i in range(100)])
        self.assertIsNone(reviews[0]["username"])
        self.assertEqual(reviews[1]["username"], "Writer")
        self.repos.users.find_many_by_ids.assert_called_once_with(["missing", "author"])
        self.repos.users.find_by_id.assert_not_called()
        self.repos.reviews.list_for_user.return_value = [{"id": "profile", "user_id": "alice"}]
        response = self.client.get("/profile/reviews", headers=self.headers)
        self.assertEqual(response.json["reviews"][0]["username"], "Alice")
        self.repos.users.find_many_by_ids.assert_called_once()

    def test_spotify_unlink_evicts_only_viewer_views_and_keeps_success_on_cache_failure(self):
        keys = spotify_keys("alice", self.user["email"])
        for key in (*keys, mobile_home_cache_key("bob")):
            self.cache.set(key, "primed")
        real_delete = self.cache.delete

        def intermittent_delete(key):
            if key == keys[0]:
                raise RedisError("synthetic")
            real_delete(key)

        with patch.object(self.cache, "delete", side_effect=intermittent_delete):
            result = self.client.post("/unlink_spotify", headers=self.headers)
        self.assertEqual(result.status_code, 200)
        self.assertEqual(self.cache.get(mobile_home_cache_key("bob")), "primed")
        # Independently attempted caches are cleared even if the first delete fails.
        for key in keys[4:]:
            self.assertIsNone(self.cache.get(key), key)

    def test_spotify_sync_and_sync_import_invalidate_after_recompute(self):
        from src.blueprints import spotify_data

        for path in ("/spotify/sync?force=true", "/spotify/import"):
            keys = spotify_keys("alice", self.user["email"])
            for key in keys:
                self.cache.set(key, "primed")

            def recompute(*_args, expected_keys=keys):
                self.assertTrue(all(self.cache.get(key) == "primed" for key in expected_keys))

            with (
                patch.object(spotify_data, "get_valid_spotify_token", return_value="synthetic"),
                patch.object(spotify_data.spotipy, "Spotify", return_value=MagicMock()),
                patch.object(spotify_data, "safe_recompute_taste_profile", side_effect=recompute) as refresh,
                patch.object(spotify_data, "import_spotify_history", return_value={"processed": 1}),
            ):
                kwargs = {"data": {"file": (io.BytesIO(b"[]"), "history.json")}, "content_type": "multipart/form-data"} if "import" in path else {}
                # Avoid unbounded mock provider pagination; optional streams are empty.
                provider = spotify_data.spotipy.Spotify.return_value
                for method in ("current_user_recently_played", "current_user_saved_tracks", "current_user_saved_albums", "current_user_followed_artists"):
                    getattr(provider, method).return_value = {}
                response = self.client.post(path, headers=self.headers, **kwargs)
            self.assertEqual(response.status_code, 201 if "import" in path else 200)
            refresh.assert_called_once()
            for key in keys:
                self.assertIsNone(self.cache.get(key), key)


class MonthlyTransportTests(unittest.TestCase):
    def test_range_keyset_keeps_utc_bounds_and_id_tie_breaker_even_on_short_pages(self):
        client = SupabaseRestClient("http://127.0.0.1:1", "test-only")
        created = "2026-02-01T03:00:00+00:00"
        start = datetime(2026, 2, 1, tzinfo=timezone.utc)
        end = datetime(2026, 3, 1, tzinfo=timezone.utc)
        client.select = MagicMock(side_effect=[[{"id": "two", "created_at": created}], [{"id": "one", "created_at": created}], []])
        seen_filters = []
        original = client.select
        client.select = lambda *args, **kwargs: (seen_filters.append(dict(kwargs["raw_filters"])), original(*args, **kwargs))[1]
        rows = list(client.iter_created_range("ratings", "alice", start, end, columns="id,created_at", batch_size=500))
        self.assertEqual([row["id"] for row in rows], ["two", "one"])
        self.assertEqual(seen_filters[0], {"and": "(created_at.gte.2026-02-01T00:00:00+00:00,created_at.lt.2026-03-01T00:00:00+00:00)"})
        self.assertIn("id.lt.two", seen_filters[1]["or"])
        self.assertIn("id.lt.one", seen_filters[2]["or"])
        self.assertEqual(original.call_args.kwargs["order"], "created_at.desc,id.desc")
        self.assertEqual(original.call_args.kwargs["user_id"], "alice")
