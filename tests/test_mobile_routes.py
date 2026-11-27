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

    def test_mobile_routes_keep_urls_methods_and_endpoint_names(self):
        expected = {
            ("mobile.mobile_home", "/mobile/home", "GET"),
            ("mobile.mobile_profile_me", "/mobile/profile/me", "GET"),
            ("mobile.mobile_entity", "/mobile/entity/<entity_type>/<entity_id>", "GET"),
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
