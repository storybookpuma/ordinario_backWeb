import importlib
import unittest
from unittest.mock import MagicMock, patch

from src.jobs.artist_releases import refresh_artist_releases
from src.utils.cache import MOBILE_CACHE_VERSION, TimedCache, mobile_entity_public_cache_key


class MobileRouteTests(unittest.TestCase):
    def setUp(self):
        self.app_module = importlib.import_module("src.app")
        self.repos = MagicMock()
        self.cache = TimedCache()
        self.app = self.app_module.create_app(
            {"TESTING": True, "REDIS_URL": None}, repos=self.repos, cache=self.cache,
        )

    def test_private_rating_summary_is_optional_and_scoped(self):
        from src.blueprints.mobile.profile import _build_mobile_profile_payload
        from src.repositories.supabase.ratings_repository import SupabaseRatingsRepository

        db = MagicMock()
        self.repos.favorites.list_with_total.return_value = ([], 0)
        self.repos.ratings = SupabaseRatingsRepository(db)
        summary = {"distribution": {"9": 1200}, "favoriteRatings": {"album:record": 9}}
        db.rpc.side_effect = [summary, RuntimeError("missing migration")]
        with (
            self.app.app_context(),
            patch("src.blueprints.mobile.profile.spotify_personal_features_enabled", return_value=False),
            patch("src.blueprints.mobile.profile.build_profile_counts", return_value={}),
        ):
            payload = _build_mobile_profile_payload(self.repos, {"_id": "viewer"})
            db.rpc.assert_called_once_with("songbox_profile_ratings", {"p_user_id": "viewer"})
            self.assertEqual(payload["ratingSummary"], summary)
            with self.assertLogs(self.app.logger, level="WARNING"):
                fallback = _build_mobile_profile_payload(self.repos, {"_id": "other"})
            self.assertIsNone(fallback["ratingSummary"])
            self.assertEqual(fallback["user"]["id"], "other")

    def test_mobile_routes_keep_urls_methods_and_endpoint_names(self):
        expected = {
            ("mobile.mobile_home", "/mobile/home", "GET"),
            ("mobile.mobile_catalog_cards", "/mobile/catalog/cards", "POST"),
            ("mobile.mobile_profile_me", "/mobile/profile/me", "GET"),
            ("mobile.mobile_entity", "/mobile/entity/<entity_type>/<entity_id>", "GET"),
            ("mobile.mobile_artist_highlights", "/mobile/entity/artist/<artist_id>/highlights", "GET"),
            ("mobile.mobile_artist_releases", "/mobile/entity/artist/<artist_id>/releases", "GET"),
            ("mobile.mobile_premium_insights", "/mobile/premium/insights", "GET"),
            ("mobile.mobile_backfill_entities", "/mobile/admin/backfill-entities", "POST"),
            ("mobile.mobile_refresh_artist_releases", "/mobile/admin/refresh-artist-releases", "POST"),
            ("mobile.mobile_prewarm", "/mobile/admin/prewarm", "POST"),
        }
        actual = {
            (rule.endpoint, rule.rule, method)
            for rule in self.app.url_map.iter_rules()
            if rule.endpoint.startswith("mobile.")
            for method in rule.methods - {"HEAD", "OPTIONS"}
        }
        self.assertEqual(actual, expected)

    def test_artist_release_worker_refreshes_and_invalidates_artist_cache(self):
        artist_id = "artist-1"
        detail_key = mobile_entity_public_cache_key("artist", artist_id)
        releases_key = f"mobile:artist_releases:{MOBILE_CACHE_VERSION}:{artist_id}:albums:30:0"
        other_key = mobile_entity_public_cache_key("artist", "artist-2")
        for key in (detail_key, releases_key, other_key):
            self.cache.set(key, {"cached": True})

        with (
            patch.object(self.app_module, "app", self.app),
            patch("src.jobs.artist_releases.get_spotify_app_token", return_value="fake-token"),
            patch("src.jobs.artist_releases.artist_releases_from_spotify", return_value=([{}], [{}])) as enrich,
        ):
            result = refresh_artist_releases(artist_id, max_items=50, force=True)

        enrich.assert_called_once_with(self.repos, artist_id, "fake-token", max_items=50)
        self.repos.artist_releases.mark_refresh_completed.assert_called_once_with(artist_id, 1, 1)
        self.assertEqual(result, {"artistId": artist_id, "refreshed": True, "albums": 1, "singles": 1})
        self.assertIsNone(self.cache.get(detail_key))
        self.assertIsNone(self.cache.get(releases_key))
        self.assertIsNotNone(self.cache.get(other_key))

    def test_highlights_auth_and_verified_credits(self):
        from flask_jwt_extended import create_access_token

        client = self.app.test_client()
        url = "/mobile/entity/artist/main/highlights"
        self.assertEqual(client.get(url).status_code, 401)
        with self.app.app_context():
            token = create_access_token(identity="viewer")
        headers = {"Authorization": "Bearer " + token, "X-Catalog-Market": "MX"}
        self.repos.users.find_basic_by_identity.return_value = {"_id": "u1", "username": "viewer"}
        self.repos.ratings.find_user_rating.return_value = None
        self.repos.ratings.summarize_entity.return_value = {
            "averageRating": 9, "ratingCount": 1, "ratingDistribution": {"9": 1},
        }
        key = mobile_entity_public_cache_key("song", "track", "MX", cache=self.cache)
        self.cache.set(key, {"song": {"id": "track", "artist_ids": ["main", "guest"]}}, ttl=60)
        response = client.post("/rate_entity", headers=headers, json={
            "rating": 9, "entityType": "song", "entityId": "track", "artist": "wrong",
        })
        self.assertEqual(response.status_code, 201, response.json)
        self.repos.ratings.credit_rated_work.assert_called_once_with("song", "track", ["main", "guest"])
        song = {"entityType": "song", "entityId": "track", "name": "Luz", "image": "cover",
                "averageRating": 9, "ratingCount": 1}
        self.repos.ratings.artist_highlights.return_value = [song]
        self.assertEqual(client.get(url, headers=headers).json, {"songs": [song], "albums": []})
        self.repos.ratings.artist_highlights.assert_called_once_with("main")

    def test_single_is_not_an_album_and_unknown_names_are_omitted(self):
        from src.services.artist_highlights import artist_highlights, credit_work

        detail = {"id": "work", "artist_ids": ["artist"], "albumType": "single"}
        credit_work(self.repos, "album", "work", detail)
        self.repos.ratings.credit_rated_work.assert_not_called()
        credit_work(self.repos, "album", "work", {**detail, "albumType": "album"})
        self.repos.ratings.credit_rated_work.assert_called_once_with("album", "work", ["artist"])
        self.repos.ratings.artist_highlights.return_value = [{"entityType": "album", "entityId": "work"}]
        self.repos.music_entities.find_many.return_value = []
        self.assertEqual(artist_highlights(self.repos, self.cache, "artist", "MX"), {"albums": [], "songs": []})
