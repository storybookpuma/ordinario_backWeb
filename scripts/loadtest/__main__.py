"""Exercise real local HTTP, Redis, RQ and PostgREST. No external target option."""

import argparse
import json
import logging
import math
import operator
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import requests
from rq import Queue, SimpleWorker

from scripts.loadtest.stack import stack
from src.services.regional_discovery import _snapshot_key

ROUTES = {
    "home": "/mobile/home",
    "search": "/search?type=song&q=demo",
    "detail": "/mobile/entity/song/song-1",
    "ranking": "/charts/top_rated?entityType=song",
    "publish": "/song/song-1/comments",
}


def percentiles(times):
    ordered = sorted(times)
    return {f"p{p}": round(ordered[math.ceil(p * len(times) / 100) - 1], 2) for p in (50, 95, 99)}


def prepare(redis):
    # Only the fresh private Redis created by stack(), never a caller-provided URL.
    pipeline = redis.pipeline(transaction=False)
    for i in range(2000):
        pipeline.set(f"songbox:background:{i}", "1", ex=600)
    for market in ("MX", "ES"):
        item = {"id": market, "name": market, "image": "https://example.invalid/cover"}
        payload = {"albums": [item], "recent": [], "artists": [item]}
        pipeline.set("songbox:" + _snapshot_key(market), json.dumps(payload), ex=900)
    pipeline.execute()


def sample(base, token, route, market, label, barrier, item):
    headers = {"X-Catalog-Market": market, "Authorization": "Bearer " + token}
    data = {"review_title": "Prueba", "comment_text": label} if route == "publish" else None
    path = ROUTES[route].replace("song-1", f"song-{item}")
    if item != 1 and route == "search":
        path += str(item)
    with requests.Session() as client:
        client.trust_env = False
        barrier.wait(timeout=10)
        start = time.perf_counter()
        try:
            response = client.request(
                "POST" if data else "GET",
                base + path,
                headers=headers,
                json=data,
                timeout=20,
                allow_redirects=False,
            )
            elapsed = (time.perf_counter() - start) * 1000
            body = response.json()
            checks = {
                "home": lambda: (
                    body["artists"][0]["id"] == market
                    and body["albums"][0]["id"] == market
                    and body["topRated"]
                ),
                "search": lambda: body["results"][0]["id"] == "track-" + market,
                "detail": lambda: (
                    body["song"]["name"] == f"Prueba song {item}" and body["song"]["ratingCount"] == 20
                ),
                "ranking": lambda: (
                    len(body["items"]) == 20 and all(r["name"] and r["image"] for r in body["items"])
                ),
                "publish": lambda: body["comment"]["comment_text"] == label,
            }
            success = response.status_code == (201 if data else 200) and bool(checks[route]())
            status = str(response.status_code) if success else "error-" + str(response.status_code)
            return (
                market,
                elapsed,
                status,
                int(response.headers["X-DB-Calls"]),
                int(response.headers["X-Provider-Calls"]),
            )
        except (requests.RequestException, KeyError, IndexError, ValueError, TypeError) as exc:
            return market, (time.perf_counter() - start) * 1000, "error-" + type(exc).__name__, 0, 0


def counters(redis):
    stats = redis.info("commandstats")
    return {
        name: stats.get("cmdstat_" + name, {}).get("calls", 0)
        for name in ("scan", "get", "setex", "eval", "mget")
    }


def exercise(local, concurrency, waves, varied):
    redis = local.redis
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        for route in ROUTES:
            local.reset_fixture()
            prepare(redis)
            for phase, count in (("cold", 1), ("warm", waves)):
                before = counters(redis)
                initial = redis.info("memory")["used_memory"]
                results = []
                start = time.perf_counter()
                for wave in range(count):
                    barrier = Barrier(concurrency)
                    futures = [
                        pool.submit(
                            sample,
                            local.base,
                            local.tokens[i],
                            route,
                            ("MX", "ES")[i % 2],
                            f"Prueba {concurrency} {phase} {wave} {i}",
                            barrier,
                            i + 1 if varied else 1,
                        )
                        for i in range(concurrency)
                    ]
                    results.extend(f.result() for f in futures)
                elapsed = time.perf_counter() - start
                delta = {k: v - before[k] for k, v in counters(redis).items()}
                memory = redis.info("memory")["used_memory"]
                summary = {
                    "users": concurrency,
                    "route": route,
                    "phase": phase,
                    "n": len(results),
                    "statuses": dict(Counter(r[2] for r in results)),
                    "errors": sum(r[2].startswith("error") for r in results),
                    "rps": round(len(results) / elapsed, 1),
                    "db": sum(r[3] for r in results),
                    "provider": sum(r[4] for r in results),
                    "redis": delta,
                    "memory_bytes": memory,
                    "delta_bytes": memory - initial,
                    **percentiles([r[1] for r in results]),
                    "markets": {
                        market: dict(Counter(r[2] for r in results if r[0] == market))
                        for market in ("MX", "ES")
                    },
                }
                logging.info(
                    "%s %s %s n=%d p95=%s errors=%d db=%s scans=%s",
                    concurrency,
                    route,
                    phase,
                    len(results),
                    summary["p95"],
                    summary["errors"],
                    summary["db"],
                    delta["scan"],
                )
                yield summary


def worker_latency(redis, n):
    queue = Queue("account-mail", connection=redis)
    jobs = [queue.enqueue(operator.add, 1, 1) for _ in range(n)]
    SimpleWorker([queue], connection=redis).work(burst=True, logging_level="WARNING")
    delays = []
    for job in jobs:
        job.refresh()
        if job.return_value() != 2:
            raise RuntimeError("Queue probe failed")
        delays.append((job.started_at - job.enqueued_at).total_seconds() * 1000)
    return {"jobs": n, **percentiles(delays)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--waves", type=int, default=4, choices=range(1, 11))
    parser.add_argument("--workers", type=int, default=2, choices=range(1, 5))
    parser.add_argument("--threads", type=int, default=4, choices=range(1, 9))
    parser.add_argument("--varied", action="store_true", help="One search and song per concurrent user")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    with stack(args.workers, args.threads) as local:
        rows = []
        for n in (1, 10, 50):
            for row in exercise(local, n, args.waves, args.varied):
                rows.append({**row, "api_rss_kib": local.rss_kib()})
        expected = 61 * (1 + args.waves)
        written = int(
            local.db.query(
                "select count(*) from public.comments where entity_id like 'song-%' and review_title='Prueba';"
            )
        )
        worker = [worker_latency(local.redis, n) for n in (1, 10, 50)]
        print(
            json.dumps({"settings": vars(args), "rows": rows, "worker": worker, "written": written}),
            flush=True,
        )
        if written != expected or any(row["errors"] for row in rows):
            raise SystemExit("Missing writes or invalid responses")


if __name__ == "__main__":
    main()
