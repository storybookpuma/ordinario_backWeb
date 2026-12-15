import importlib
import operator
import os
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import MagicMock, patch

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


    def test_reserved_rq_ids_enqueue_from_all_maintenance_callers(self):
        from rq import Queue
        from rq.job import Job

        from src.blueprints import favorites
        from src.blueprints.mobile import admin
        from src.jobs import taste_profile
        from src.services import artist_releases, rating_effects
        from src.utils.jobs import stable_job_id

        app_module = importlib.import_module("src.app")
        queue = Queue(self.prefix, connection=self.cache.client)
        repos = MagicMock()
        repos.artist_releases.should_refresh.return_value = True
        config = {"TESTING": True, "REDIS_URL": os.environ["REDIS_TEST_URL"], "IS_PRODUCTION": False}
        app = app_module.create_app(config, repos=repos, cache=self.cache)
        user_rating = {"_id": f"{self.prefix}:rating", "email": "rate@example.invalid"}
        user_favorite = {"_id": f"{self.prefix}:favorite", "email": "fav@example.invalid"}
        selected_artist = f"{self.prefix}:manual"
        suggested_artist = f"{self.prefix}:auto"
        expected = {
            stable_job_id("taste-profile", user_rating["_id"]): ("src.jobs.taste_profile.recompute_taste_profile_job", user_rating["email"]),
            stable_job_id("taste-profile", user_favorite["_id"]): ("src.jobs.taste_profile.recompute_taste_profile_job", user_favorite["email"]),
            stable_job_id("artist-releases", selected_artist): ("src.jobs.artist_releases.refresh_artist_releases", selected_artist),
            stable_job_id("artist-releases", suggested_artist): ("src.jobs.artist_releases.refresh_artist_releases", suggested_artist),
        }
        try:
            with (
                patch.object(taste_profile, "create_queue", return_value=queue),
                patch.object(admin, "create_queue", return_value=queue),
                patch.object(artist_releases, "create_queue", return_value=queue),
                patch.dict(os.environ, {"BACKFILL_SECRET": "synthetic-only"}),
            ):
                with app.app_context():
                    app.config["SPOTIFY_PERSONAL_FEATURES"] = True
                    repos.ratings.summarize_entity.return_value = {
                        "averageRating": 8, "ratingCount": 1, "ratingDistribution": {"8": 1},
                    }
                    rating_effects.refresh_rating_views(
                        repos, None, config["REDIS_URL"], user_rating, "album", "album-id", 8, action="rate",
                    )
                    favorites._refresh_after_change(user_favorite, "song", "song-id", changed=True)
                    self.assertIsNotNone(artist_releases.enqueue_artist_release_refresh(repos, suggested_artist))
                response = app.test_client().post(
                    "/mobile/admin/refresh-artist-releases",
                    json={"artistId": selected_artist, "force": True},
                    headers={"X-Backfill-Secret": "synthetic-only"},
                )
                self.assertEqual(response.status_code, 202, response.json)
                self.assertEqual(response.json["jobId"], stable_job_id("artist-releases", selected_artist))

            self.assertEqual(set(queue.job_ids), expected.keys())
            for job_id, (target, argument) in expected.items():
                self.assertRegex(job_id, r"^songbox-[a-z-]+-[0-9a-f]{64}$")
                job = Job.fetch(job_id, connection=self.cache.client)
                self.assertEqual(job.func_name, target)
                self.assertEqual(job.args, (argument,))
                self.assertTrue(job.retry_intervals)
                if job.id == response.json["jobId"]:
                    self.assertEqual(job.kwargs, {"force": True})
        finally:
            queue.delete(delete_jobs=True)
