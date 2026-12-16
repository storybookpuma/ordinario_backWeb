import os
import threading
import time
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock, patch

from redis.exceptions import RedisError

from src.app import create_app, create_session_token
from src.blueprints.mobile import home
from src.utils.cache import RedisCache, TimedCache, mobile_home_cache_key


class HomeCacheCoalescingTests(unittest.TestCase):
    def setUp(self):
        self.repos = Mock()
        self.repos.users.find_session_by_identity.side_effect = lambda uid: {"_id": uid, "following": []}

    def make_app(self, cache):
        return create_app({"TESTING": True, "IS_PRODUCTION": False, "REDIS_URL": None}, repos=self.repos, cache=cache)

    def get_home(self, app, identity):
        with app.app_context():
            auth = {"Authorization": f"Bearer {create_session_token(identity)}"}
        with app.test_client() as client:
            return client.get("/mobile/home", headers=auth)

    @unittest.skipUnless(os.getenv("REDIS_TEST_URL"), "requires isolated Redis")
    def test_concurrent_misses_share_one_build_across_apps_without_sharing_between_users(self):
        namespace = f"home-test-{uuid.uuid4().hex}"
        first, second = [RedisCache(os.environ["REDIS_TEST_URL"], key_prefix=namespace) for _ in range(2)]
        apps = [self.make_app(cache) for cache in (first, second)]
        calls = []
        lock = threading.Lock()
        def build(_repos, user, _identity):
            with lock:
                calls.append(user["_id"])
            time.sleep(0.055)
            return {"viewer": user["_id"], "source": "synthetic"}, 60
        try:
            with patch.object(home, "build_mobile_home", side_effect=build):
                with ThreadPoolExecutor(max_workers=10) as workers:
                    results = list(workers.map(lambda i: self.get_home(apps[i % 2], "alice"), range(10)))
                self.assertTrue(all(r.status_code == 200 and r.json["viewer"] == "alice" for r in results))
                self.assertEqual(calls, ["alice"])
                bob = self.get_home(apps[1], "bob")
                self.assertEqual(bob.json["viewer"], "bob")
                self.assertEqual(calls, ["alice", "bob"])
                self.assertEqual(self.get_home(apps[0], "alice").json["viewer"], "alice")
                self.assertEqual(calls, ["alice", "bob"])
        finally:
            first.clear()

    def test_cache_fill_failure_does_not_discard_successful_payload(self):
        cache = TimedCache()
        app = self.make_app(cache)
        original = cache.set
        def set_value(key, value, ttl=None):
            if key == mobile_home_cache_key("alice"):
                raise RedisError("synthetic write failure")
            return original(key, value, ttl)
        with (
            patch.object(cache, "set", side_effect=set_value),
            patch.object(home, "build_mobile_home", return_value=({"source": "synthetic"}, 60)),
        ):
            result = self.get_home(app, "alice")
        self.assertEqual(result.status_code, 200)
        self.assertEqual(result.json["edition"]["market"], "MX")
        self.assertEqual(set(result.json), {"source", "edition"})
        self.assertEqual(result.json["source"], "synthetic")

    @unittest.skipUnless(os.getenv("REDIS_TEST_URL"), "requires isolated Redis")
    def test_contender_can_fall_back_without_overwriting_owner_cache(self):
        cache = RedisCache(os.environ["REDIS_TEST_URL"], key_prefix=f"home-lease-{uuid.uuid4().hex}")
        app = self.make_app(cache)
        key = mobile_home_cache_key("alice", cache=cache)
        release = cache.acquire_build_lock(key, wait_seconds=0, lease_seconds=10)
        self.assertIsNotNone(release)
        try:
            with patch.object(home, "build_mobile_home", return_value=({"source": "fallback"}, 60)):
                result = self.get_home(app, "alice")
            self.assertEqual(result.status_code, 200)
            self.assertEqual(result.json["edition"]["market"], "MX")
            self.assertEqual(set(result.json), {"source", "edition"})
            self.assertEqual(result.json["source"], "fallback")
            self.assertIsNone(cache.get(key))
        finally:
            release()
            cache.clear()
