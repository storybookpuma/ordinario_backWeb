import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from time import sleep
from unittest.mock import Mock, patch
from uuid import uuid4

from src.repositories.supabase.ratings_repository import SupabaseRatingsRepository
from src.services.catalog_limits import BACKOFF_KEY
from src.utils.cache import (
    CacheBuildBusy,
    RedisCache,
    get_or_build,
    invalidate_groups,
    mobile_entity_public_cache_key,
    scoped_key,
)


class AuthorQueries(unittest.TestCase):
    def test_only_visible_authors_are_requested(self):
        client = Mock()
        client.select.return_value = [{"user_id": "b", "rating": 8}]
        ratings = SupabaseRatingsRepository(client)
        self.assertEqual(ratings.for_authors("album", "x", set()), {})
        client.select.assert_not_called()
        self.assertEqual(ratings.for_authors("album", "x", {"b", "a"}), {"b": 8})
        client.select.assert_called_once_with(
            "ratings", columns="user_id,rating", entity_type="album", entity_id="x", user_id_in="a,b"
        )


@unittest.skipUnless(os.getenv("REDIS_TEST_URL"), "Requires disposable Redis")
class RedisReadTests(unittest.TestCase):
    def setUp(self):
        prefix = f"phase3-test-{uuid4().hex}"
        self.clients = [RedisCache(os.environ["REDIS_TEST_URL"], key_prefix=prefix) for _ in range(2)]
        self.first, self.second = self.clients
        for cache in self.clients:
            self.addCleanup(cache.client.close)
        self.addCleanup(self.first.clear)

    def test_only_one_public_build_for_ten_readers(self):
        barrier = Barrier(10)
        builds = []

        def build():
            builds.append(1)
            sleep(0.04)
            return {"ratingCount": 1200}, True

        def load(i):
            cache = self.clients[i % 2]
            barrier.wait(timeout=5)
            key = mobile_entity_public_cache_key("song", "x", "MX", cache=cache)
            return get_or_build(cache, key, build, ttl=90)

        with ThreadPoolExecutor(max_workers=10) as pool:
            results = list(pool.map(load, range(10)))
        self.assertEqual(results, [{"ratingCount": 1200}] * 10)
        self.assertEqual(len(builds), 1)

    def test_session_lookup_checks_both_revocation_and_account_cutoff(self):
        from src.app import check_if_token_revoked, create_app

        app = create_app({"TESTING": True, "REDIS_URL": None}, repos=Mock(), cache=self.first)
        claims = {"sub": "viewer", "jti": "example", "iat": 10}
        with (
            app.app_context(),
            patch.object(self.first.client, "mget", wraps=self.first.client.mget) as batch,
        ):
            self.first.set("session_subject:viewer", 0)
            self.assertFalse(check_if_token_revoked({}, claims))
            self.second.set("session_subject:viewer", 11)
            self.assertTrue(check_if_token_revoked({}, claims))
            self.second.set("session_subject:viewer", 0)
            self.second.set("jwt:blocklist:example", True)
            self.assertTrue(check_if_token_revoked({}, claims))
            self.assertFalse(check_if_token_revoked({}, {**claims, "jti": "other"}))
            self.assertEqual(batch.call_count, 4)

    def test_no_scan_no_resurrected_writer_and_scoped_markets(self):
        family = "comments:song:item:"
        other = scoped_key(self.first, "comments:song:other:", "page")
        self.first.set(other, "unrelated")
        old = scoped_key(self.first, family, "page")
        with patch.object(self.first.client, "scan_iter", side_effect=AssertionError("unexpected scan")):
            invalidate_groups(self.first, family, "activity:")
        current = scoped_key(self.second, family, "page")
        self.first.set(old, "late", ttl=30)
        self.assertNotEqual(current, old)
        self.assertIsNone(self.second.get(current))
        self.assertEqual(self.second.get(other), "unrelated")
        self.assertIn(self.first.ttl(old), range(1, 31))
        self.assertNotEqual(
            mobile_entity_public_cache_key("song", "x", "MX", cache=self.first),
            mobile_entity_public_cache_key("song", "x", "ES", cache=self.first),
        )

    def test_lock_timeout_and_failure_never_publish_or_strand_a_lock(self):
        release = self.first.acquire_build_lock("busy", wait_seconds=0, lease_seconds=5)
        self.assertIsNotNone(release)
        try:
            with self.assertRaises(CacheBuildBusy):
                get_or_build(self.second, "busy", self.fail, ttl=30, wait_seconds=0.02)
        finally:
            release()
        with self.assertRaises(ValueError):
            get_or_build(self.second, "busy", Mock(side_effect=ValueError), ttl=30)
        self.assertIsNone(get_or_build(self.first, "busy", lambda: (None, False), ttl=30))
        self.assertEqual(get_or_build(self.second, "busy", lambda: ([], True), ttl=30), [])
        self.assertEqual(get_or_build(self.first, "busy", self.fail, ttl=30), [])

    def test_prefix_wildcards_are_literal(self):
        self.first.set("abc*]:test", 1)
        self.first.set("abcZ]:test", 2)
        self.first.delete_prefix("abc*]:")
        self.assertIsNone(self.first.get("abc*]:test"))
        self.assertEqual(self.first.get("abcZ]:test"), 2)

    def test_concurrent_pauses_keep_longest_expiry(self):
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(
                pool.map(
                    lambda delay: self.clients[delay % 2].extend_pause(BACKOFF_KEY, delay),
                    [83, 4, 16, 5, 64, 7, 2, 3],
                )
            )
        self.assertGreaterEqual(self.second.ttl(BACKOFF_KEY), 81)
        self.assertTrue(self.first.get(BACKOFF_KEY))
