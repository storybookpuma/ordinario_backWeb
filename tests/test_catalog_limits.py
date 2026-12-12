import time
import unittest
from unittest.mock import Mock, patch

from flask import Flask
from redis.exceptions import RedisError
from requests import RequestException
from spotipy import SpotifyException

from src.services.catalog_limits import BACKOFF_KEY, catalog_call, catalog_pages, retry_seconds
from src.utils.api import rate_limit
from src.utils.cache import TimedCache


class CatalogLimitTests(unittest.TestCase):
    def setUp(self):
        self.app = Flask(__name__)
        self.cache = TimedCache()
        self.app.extensions["cache"] = self.cache

    def test_missing_cover_does_not_hide_the_other_items(self):
        from src.services import catalog_cards

        client = Mock()
        client.album.side_effect = [
            SpotifyException(404, -1, "Missing"),
            {"name": "Example", "images": [{"url": "https://example.invalid/image"}]},
        ]
        with (
            self.app.app_context(),
            patch.object(catalog_cards, "get_spotify_app_token", return_value="test"),
            patch.object(catalog_cards, "catalog_client", return_value=client),
        ):
            cards = catalog_cards._fill_cold_cards(self.cache, "MX", [("album", "a"), ("album", "b")])
        self.assertEqual(len(cards), 1)
        self.assertEqual(next(iter(cards.values()))["name"], "Example")
        self.assertFalse(self.cache.get(BACKOFF_KEY))

    def test_local_ceiling_is_shared_and_expires(self):
        self.app.config["CATALOG_REQUESTS_PER_MINUTE"] = 2
        fetch = Mock(return_value=1)
        with self.app.app_context():
            for _ in range(2):
                catalog_call(fetch)
            with self.assertRaises(SpotifyException) as limited:
                catalog_call(fetch)
            self.assertEqual(limited.exception.http_status, 429)
            self.assertGreaterEqual(retry_seconds(limited.exception), 59)
            self.assertEqual(fetch.call_count, 2)
            with patch("src.utils.cache.time") as clock:
                clock.time.return_value = time.time() + 61
                self.assertEqual(catalog_call(fetch), 1)
            self.assertEqual(fetch.call_count, 3)

    def test_retry_after_uses_valid_seconds_and_shared_scope(self):
        for raw in (None, -1, 0, "", "invalid", 2**60):
            self.assertEqual(retry_seconds(SpotifyException(429, -1, "", headers={"Retry-After": raw})), 15)
        with self.app.app_context():
            with self.assertRaises(SpotifyException):
                catalog_call(Mock(side_effect=SpotifyException(429, -1, "", headers={"retry-after": "45"})))
            with self.assertRaises(SpotifyException):
                catalog_call(self.fail)
            self.assertEqual(self.cache.ttl(BACKOFF_KEY), 45)

    def test_no_live_traffic_when_distributed_budget_is_unavailable(self):
        with self.app.app_context(), patch.object(self.cache, "ttl", side_effect=RedisError):
            with self.assertRaises(RequestException):
                catalog_call(self.fail)

    def test_cycle_or_overflow_never_look_complete(self):
        client = Mock()
        client.next.return_value = {"next": "a"}
        with self.assertRaises(RequestException):
            list(catalog_pages(client, {"next": "a"}, max_pages=5))
        client.next.assert_called_once()
        with self.assertRaises(RequestException):
            list(catalog_pages(client, {"next": "b"}, max_pages=1))
        client.next.assert_called_once()

    def test_client_rate_limit_includes_backoff(self):
        @self.app.get("/test")
        @rate_limit(1, 15)
        def handle():
            return "ok"

        client = self.app.test_client()
        self.assertEqual(client.get("/test").status_code, 200)
        limited = client.get("/test")
        self.assertEqual(limited.status_code, 429)
        self.assertEqual(limited.headers["Retry-After"], "15")
