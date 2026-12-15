import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Lock
from time import sleep
from unittest.mock import MagicMock, patch

from requests import Timeout

from src.services import search
from src.utils.cache import TimedCache


class LockingCache(TimedCache):
    def __init__(self):
        super().__init__()
        self.build = Lock()

    def acquire_build_lock(self, key, *, wait_seconds, lease_seconds):
        return self.build.release if self.build.acquire(timeout=wait_seconds) else None


class CatalogCoalescingTests(unittest.TestCase):
    def setUp(self):
        self.cache = LockingCache()
        self.repos = MagicMock()
        self.repos.music_entities.search.return_value = []

    def call(self, actor):
        return search.search_catalog(
            self.repos, self.cache, "album", "synth", 10, 0, user_id=actor, identity=actor,
        )

    def test_cold_concurrent_accounts_share_one_app_query_and_warm_reuses_it(self):
        barrier = Barrier(8)

        def query(actor):
            barrier.wait(timeout=3)
            return self.call(actor)

        def provider(*args, **kwargs):
            sleep(0.1)
            return [{"id": "fixture", "name": "Synth"}]

        with (
            patch.object(search, "get_valid_spotify_token", return_value=None),
            patch.object(search, "get_spotify_app_token", return_value="fixture-app"),
            patch.object(search, "spotify_search_results", side_effect=provider) as fetch,
            ThreadPoolExecutor(max_workers=8) as pool,
        ):
            results = list(pool.map(query, map(str, range(8))))
            self.assertTrue(all(value["results"][0]["id"] == "fixture" for value in results))
            self.assertEqual(self.call("warm")["results"], results[0]["results"])
            fetch.assert_called_once()
            self.assertFalse(self.cache.build.locked())

    def test_linked_accounts_are_isolated_and_provider_failures_not_cached(self):
        with (
            patch.object(search, "get_valid_spotify_token", side_effect=lambda identity, _: identity),
            patch.object(search, "spotify_search_results", side_effect=[
                Timeout(), [{"id": "alice", "name": "Synth"}], [{"id": "bob", "name": "Synth"}],
            ]) as fetch,
        ):
            with self.assertRaises(search.CatalogSearchUnavailable):
                self.call("alice")
            self.assertEqual(self.call("alice")["results"][0]["id"], "alice")
            self.assertEqual(self.call("bob")["results"][0]["id"], "bob")
            self.assertEqual(self.call("alice")["results"][0]["id"], "alice")
            self.assertEqual(fetch.call_count, 3)

    def test_app_market_is_applied_to_spotify_and_caches_are_isolated(self):
        provider = MagicMock()
        provider.search.side_effect = lambda **kw: {
            "albums": {"items": [{"id": kw["market"], "name": "Synth"}]},
        }
        with (
            patch.object(search, "get_valid_spotify_token", return_value=None),
            patch.object(search, "get_spotify_app_token", return_value="fixture-app"),
            patch.object(search.spotipy, "Spotify", return_value=provider),
        ):
            for market in ("MX", "GB", "MX"):
                result = search.search_catalog(
                    self.repos, self.cache, "album", "synth", 10, 0,
                    user_id="alice", identity="alice", market=market,
                )
                self.assertEqual(result["results"][0]["id"], market)
            self.assertEqual([call.kwargs["market"] for call in provider.search.call_args_list], ["MX", "GB"])
            self.assertEqual(self.repos.music_entities.search.call_count, 2)

    def test_linked_search_leaves_market_to_spotify_account(self):
        provider = MagicMock()
        provider.search.return_value = {"albums": {"items": []}}
        with (
            patch.object(search, "get_valid_spotify_token", return_value="fixture-linked"),
            patch.object(search, "get_spotify_app_token") as app_token,
            patch.object(search.spotipy, "Spotify", return_value=provider),
        ):
            search.search_catalog(
                self.repos, self.cache, "album", "synth", 10, 0,
                user_id="alice", identity="alice", market="GB",
            )
            self.assertNotIn("market", provider.search.call_args.kwargs)
            app_token.assert_not_called()
