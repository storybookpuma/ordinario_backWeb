import json
import operator
import os
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch
from uuid import uuid4

from flask import Flask
from requests import Timeout
from rq import Queue, SimpleWorker
from rq.utils import utcformat

from src.services import operations
from src.services import regional_discovery as regional
from src.services.catalog_limits import BACKOFF_KEY
from src.utils.cache import RedisCache, TimedCache


class ScheduledCache(TimedCache):
    def acquire_build_lock(self, *args, **kwargs):
        return lambda: None


class RegionalTests(unittest.TestCase):
    def setUp(self):
        self.cache = ScheduledCache()
        self.snapshot = {"albums": [], "artists": [{"id": "example"}], "recent": []}

    def test_overlap_ticks_choose_one_missing_market_then_wait_for_expiry(self):
        with (
            patch.object(regional, "get_spotify_app_token", return_value="fixture"),
            patch.object(regional, "build_regional_discovery", return_value=self.snapshot) as build,
            patch("src.utils.cache.time") as clock,
        ):
            clock.time.return_value = 10
            first = regional.refresh_due_market(self.cache)
            self.assertEqual(first["status"], "updated")
            self.assertEqual(regional.refresh_due_market(self.cache)["status"], "busy")
            clock.time.return_value += 60
            second = regional.refresh_due_market(self.cache)
            self.assertEqual({first["market"], second["market"]}, {"MX", "ES"})
            clock.time.return_value += 539
            self.assertEqual(regional.refresh_due_market(self.cache)["status"], "fresh_or_deferred")
            clock.time.return_value += 1
            refreshed = regional.refresh_due_market(self.cache)
            self.assertEqual(refreshed["market"], first["market"])
            self.assertEqual(build.call_count, 3)
            self.assertEqual(self.cache.ttl(regional._snapshot_key(first["market"])), 900)
            self.assertEqual(self.cache.ttl(regional._snapshot_key(second["market"])), 360)

    def test_failure_does_not_starve_other_market_or_extend_old_content(self):
        with (
            patch.object(regional, "get_spotify_app_token", return_value="fixture"),
            patch.object(
                regional, "build_regional_discovery", side_effect=[Timeout(), self.snapshot]
            ) as build,
            patch("src.utils.cache.time") as clock,
        ):
            clock.time.return_value = 50
            for market in ("MX", "ES"):
                self.cache.set(regional._snapshot_key(market), self.snapshot, ttl=100)
            first = regional.refresh_due_market(self.cache)
            self.assertEqual(first["status"], "unavailable")
            clock.time.return_value += 60
            second = regional.refresh_due_market(self.cache)
            self.assertNotEqual(second["market"], first["market"])
            self.assertEqual(second["status"], "updated")
            self.assertEqual(self.cache.ttl(regional._snapshot_key(first["market"])), 40)
            self.cache.extend_pause(BACKOFF_KEY, 200)
            clock.time.return_value += 120
            self.assertIsNone(regional.read_regional_discovery(self.cache, first["market"]))
            self.assertEqual(regional.refresh_due_market(self.cache)["status"], "rate_limited")
            self.assertEqual(build.call_count, 2)


@unittest.skipUnless(os.getenv("REDIS_TEST_URL"), "Requires disposable Redis")
class OperationsTests(unittest.TestCase):
    def setUp(self):
        self.prefix = uuid4().hex
        self.app = Flask(__name__)
        self.app.config.update(REDIS_URL=os.environ["REDIS_TEST_URL"], IS_PRODUCTION=False)
        self.cache = RedisCache(self.app.config["REDIS_URL"], key_prefix=self.prefix)
        self.addCleanup(self.cache.client.close)
        self.addCleanup(self.cache.clear)
        self.repos = Mock()
        self.repos.users.client.select_one.return_value = None
        self.repos.users.client.count_exact.return_value = 0
        self.app.extensions.update(cache=self.cache, repositories=self.repos)
        self.app.cli.add_command(operations.operations_check)

    def test_moderation_probe_only_reads_the_oldest_timestamp_and_count(self):
        db = self.repos.users.client
        db.select_one.return_value = {
            "created_at": (datetime.now(timezone.utc) - timedelta(hours=25)).isoformat()
        }
        db.count_exact.return_value = 12
        with self.app.app_context():
            report = operations.health_report([], False)
        self.assertEqual(report["alerts"], ["moderation.backlog"])
        self.assertEqual(report["moderation"]["pending"], 12)
        db.select_one.assert_called_once_with(
            "content_reports", status="open", columns="created_at", order="created_at.asc"
        )

    def test_real_worker_heartbeat_age_failures_and_recovery(self):
        queue = Queue(self.prefix, connection=self.cache.client)
        self.addCleanup(queue.delete, delete_jobs=True)
        with self.app.app_context():
            cold = operations.health_report([queue.name], True)
            self.assertIn(queue.name + ".no_worker", cold["alerts"])
            self.assertIn("MX.expiring", cold["alerts"])
            worker = SimpleWorker([queue], connection=self.cache.client)
            worker.register_birth()
            self.addCleanup(worker.register_death)
            job = queue.enqueue(operator.add, 1, 2)
            self.cache.client.hset(
                job.key, "enqueued_at", utcformat(datetime.now(timezone.utc) - timedelta(seconds=335))
            )
            report = operations.health_report([queue.name], False)
            self.assertEqual(report["queues"][queue.name]["workers"], 1)
            self.assertEqual(report["alerts"], [queue.name + ".backlog"])
            self.assertEqual(queue.count, 1)
            job.delete()
            self.assertEqual(operations.health_report([queue.name], False)["alerts"], [])

    def test_cli_nonzero_and_recovery_do_not_leak_job_data(self):
        self.repos.users.client.select.side_effect = Timeout("do-not-print")
        runner = self.app.test_cli_runner()
        with patch.object(
            operations, "_queue_status", return_value={"workers": 1, "oldest_s": 0, "failed": 1}
        ):
            failure = runner.invoke(args=["operations-check"])
        self.assertEqual(failure.exit_code, 1)
        self.assertNotIn("do-not-print", failure.output)
        self.assertEqual(json.loads(failure.output)["alerts"], ["database", "account-mail.failed"])
        self.repos.users.client.select.side_effect = None
        with patch.object(
            operations, "_queue_status", return_value={"workers": 1, "oldest_s": 0, "failed": 0}
        ):
            healthy = runner.invoke(args=["operations-check"])
        self.assertEqual(healthy.exit_code, 0)
        self.assertEqual(json.loads(healthy.output)["alerts"], [])
