from unittest import TestCase
from unittest.mock import Mock, patch

from requests import Timeout
from spotipy import SpotifyException

from src.services.catalog_cards import enrich_saved_favorites, remember_catalog_cards
from src.utils.cache import TimedCache


class SavedFavoriteCardTests(TestCase):
    def setUp(self):
        self.cache = TimedCache()
        self.repos = Mock()
        self.repos.music_entities.find_many.return_value = []
        self.items = [{"entityType": "album", "entityId": f"{offset:022d}", "image": None, "name": None}
                      for offset in range(1, 5)]

    def test_ephemeral_cards_are_market_specific_and_never_change_saved_items(self):
        card = {"id": self.items[0]["entityId"], "name": "Fixture MX", "image": "https://example.invalid/mx"}
        remember_catalog_cards(self.cache, "MX", "album", [card])
        remember_catalog_cards(self.cache, "JP", "album", [{**card, "name": "Fixture JP", "image": None}])
        self.assertEqual(enrich_saved_favorites(self.items[:1], self.repos, self.cache, "MX")[0]["image"], card["image"])
        self.assertIsNone(enrich_saved_favorites(self.items[:1], self.repos, self.cache, "JP")[0]["image"])
        self.assertIsNone(self.items[0]["name"])
        self.repos.music_entities.upsert.assert_not_called()

    @patch("src.services.catalog_cards.spotipy.Spotify")
    @patch("src.services.catalog_cards.get_spotify_app_token", return_value="token")
    def test_cold_work_is_bounded_and_a_warm_shelf_makes_no_calls(self, _token, sp):
        client = sp.return_value
        client.album.side_effect = lambda entity_id, **_: {
            "id": entity_id, "name": "Fixture", "images": [{"url": "https://example.invalid/art"}],
        }
        first = enrich_saved_favorites(self.items, self.repos, self.cache, "MX")
        self.assertEqual(sum(bool(item["image"]) for item in first), 2)
        self.assertEqual(client.album.call_count, 2)
        self.repos.music_entities.find_many.assert_called_once_with(
            "album", [item["entityId"] for item in self.items], display_only=True,
        )
        second = enrich_saved_favorites(self.items, self.repos, self.cache, "MX")
        self.assertTrue(all(item["image"] for item in second))
        third = enrich_saved_favorites(self.items, self.repos, self.cache, "MX")
        self.assertEqual(second, third)
        self.assertEqual(client.album.call_count, 4)
        self.assertFalse(any(item["image"] for item in self.items))

    @patch("src.services.catalog_cards.spotipy.Spotify")
    @patch("src.services.catalog_cards.get_spotify_app_token", return_value="token")
    def test_timeout_and_rate_limit_keep_every_favorite_and_pause_cold_reads(self, _token, sp):
        for error in (Timeout(), SpotifyException(429, -1, "Fixture", headers={"Retry-After": "90"})):
            with self.subTest(error=type(error).__name__):
                self.cache.clear()
                album = sp.return_value.album
                album.reset_mock()
                album.side_effect = error
                for market in ("MX", "JP", "MX"):
                    self.assertEqual(enrich_saved_favorites(self.items, self.repos, self.cache, market), self.items)
                self.assertEqual(album.call_count, 1)

    @patch("src.services.catalog_cards.spotipy.Spotify")
    @patch("src.services.catalog_cards.get_spotify_app_token", return_value="token")
    def test_historical_id_as_name_with_existing_cover(self, _token, sp):
        album = self.items[0]["entityId"]
        saved = {"entityType": "album", "entityId": album, "name": album, "image": "original"}
        self.repos.music_entities.find_many.return_value = [
            {"spotify_id": album, "name": album, "image": "original"},
        ]
        sp.return_value.album.return_value = {"name": "Álbum recuperado", "images": []}
        card, = enrich_saved_favorites([saved], self.repos, self.cache, "MX")
        self.assertEqual(card, {**saved, "name": "Álbum recuperado"})
        self.assertEqual(saved["name"], album)
