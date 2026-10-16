import operator
import os
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor

from src.utils.cache import RedisCache


@unittest.skipUnless(os.getenv("REDIS_TEST_URL"), "Set REDIS_TEST_URL to run real Redis/RQ tests")
class RedisIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.prefix = f"songbox-test-{uuid.uuid4().hex}"
        self.cache = RedisCache(os.environ["REDIS_TEST_URL"], key_prefix=self.prefix)

    def tearDown(self):
        self.cache.clear()
        self.cache.client.close()

    def test_oauth_code_can_only_be_consumed_once_under_concurrency(self):
        self.cache.set("oauth-code", {"user_id": "u"}, ttl=60)
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(lambda _: self.cache.pop("oauth-code"), range(30)))
        self.assertEqual(sum(value is not None for value in results), 1)

    def test_rate_limit_counter_is_atomic_and_has_ttl(self):
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(lambda _: self.cache.increment("counter", ttl=60), range(30)))
        self.assertEqual(sorted(results), list(range(1, 31)))
        self.assertGreater(self.cache.client.ttl(self.cache._key("counter")), 0)

    def test_rq_worker_executes_job_with_owner_metadata(self):
        from rq import Queue, SimpleWorker
        queue = Queue(self.prefix, connection=self.cache.client)
        job = queue.enqueue(operator.add, 2, 3, meta={"user_id": "test-owner"})
        try:
            SimpleWorker([queue], connection=self.cache.client).work(burst=True)
            job.refresh()
            self.assertEqual(job.result, 5)
            self.assertEqual(job.meta["user_id"], "test-owner")
        finally:
            job.delete()
            queue.delete(delete_jobs=True)
