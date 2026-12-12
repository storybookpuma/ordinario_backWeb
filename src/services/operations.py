"""On-demand infrastructure checks. Emit counts, never payloads or credentials."""

import json
import logging
from datetime import datetime, timezone

import click
from flask import current_app
from flask.cli import with_appcontext
from redis.exceptions import RedisError
from rq import Queue, Worker
from rq.job import Job
from rq.utils import utcparse

from .catalog_limits import remaining_pause
from .regional_discovery import EDITORIAL_ARTISTS, _snapshot_key

logger = logging.getLogger(__name__)


def dependency_status():
    app = current_app
    status = {"database": "ok", "redis": "not_configured"}
    try:
        app.extensions["repositories"].users.client.select("app_users", limit=1, columns="id")
    except Exception:
        logger.warning("event=dependency_unavailable service=database")
        status["database"] = "unavailable"

    if app.config["REDIS_URL"] or app.config["IS_PRODUCTION"]:
        cache = app.extensions["cache"]
        try:
            status["redis"] = (
                "ok" if getattr(cache, "client", None) and cache.client.ping() else "unavailable"
            )
        except Exception:
            status["redis"] = "unavailable"
        if status["redis"] == "unavailable":
            logger.warning("event=dependency_unavailable service=redis")
    return status


def _age(timestamp, now):
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)
    return max(0, int((now - timestamp).total_seconds()))


def _queue_status(connection, name, workers, now):
    queue = Queue(name, connection=connection)
    head = queue.get_job_ids(offset=0, length=1)
    # A worker may dequeue the job between reads. Never fetch or unpickle its body.
    enqueued = connection.hget(Job.key_for(head[0]), "enqueued_at") if head else None
    return {
        "workers": sum(
            name in worker.queue_names()
            and worker.last_heartbeat is not None
            and _age(worker.last_heartbeat, now) <= worker.worker_ttl
            for worker in workers
        ),
        "pending": queue.count,
        "oldest_s": _age(utcparse(enqueued.decode()), now) if enqueued else 0,
        "failed": queue.failed_job_registry.get_job_count(cleanup=False),
    }


def health_report(queues, regional, report_age_hours=24):
    dependencies = dependency_status()
    alerts = [key for key, status in dependencies.items() if status != "ok"]
    report = {"dependencies": dependencies, "alerts": alerts, "queues": {}}
    now = datetime.now(timezone.utc)
    if dependencies["database"] == "ok":
        try:
            db = current_app.extensions["repositories"].users.client
            oldest = db.select_one(
                "content_reports", status="open", columns="created_at", order="created_at.asc"
            )
            age = _age(datetime.fromisoformat(oldest["created_at"]), now) if oldest else 0
            report["moderation"] = {
                "oldest_s": age,
                "pending": db.count_exact("content_reports", status="open"),
            }
            if age >= report_age_hours * 3600:
                alerts.append("moderation.backlog")
        except Exception:
            alerts.append("moderation_probe_failed")
    if dependencies["redis"] != "ok":
        return report
    cache = current_app.extensions["cache"]
    try:
        workers = Worker.all(connection=cache.client)
        for name in queues:
            data = _queue_status(cache.client, name, workers, now)
            report["queues"][name] = data
            if not data["workers"]:
                alerts.append(f"{name}.no_worker")
            if data["oldest_s"] > 300:
                alerts.append(f"{name}.backlog")
            if data["failed"]:
                alerts.append(f"{name}.failed")
        report["catalog_pause_s"] = remaining_pause(cache)
        if regional:
            ttl = {market: cache.ttl(_snapshot_key(market)) for market in EDITORIAL_ARTISTS}
            report["regional_ttl_s"] = ttl
            alerts.extend(f"{market}.expiring" for market, seconds in ttl.items() if seconds < 120)
    except (RedisError, ValueError, TypeError):
        alerts.append("queue_probe_failed")
    return report


@click.command("operations-check")
@click.option(
    "--queue",
    "queues",
    multiple=True,
    default=("account-mail",),
    type=click.Choice(("account-mail", "spotify", "spotify-imports")),
)
@click.option("--regional", is_flag=True, help="Expect fresh regional catalogs.")
@click.option("--report-age-hours", type=click.IntRange(min=1), default=24, show_default=True)
@with_appcontext
def operations_check(queues, regional, report_age_hours):
    """Output a JSON report and exit nonzero when action is needed."""
    report = health_report(queues, regional, report_age_hours)
    click.echo(json.dumps(report, sort_keys=True))
    if report["alerts"]:
        raise click.exceptions.Exit(1)
