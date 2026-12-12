"""One provider pause for the entire public catalog, independent of country or query."""

import logging

import spotipy

from flask import current_app, has_app_context
from redis.exceptions import RedisError
from requests import RequestException, Session
from spotipy import SpotifyException

logger = logging.getLogger(__name__)
BACKOFF_KEY = "catalog:provider:pause"
BUDGET_KEY = "catalog:provider:requests"


def catalog_client(token, *, timeout=3):
    # Spotipy's default status retry adapter can turn a 5xx into a 429
    # without the original headers, even with status_retries=0.
    return spotipy.Spotify(
        auth=token,
        requests_timeout=timeout,
        requests_session=Session(),
        retries=0,
        status_retries=0,
    )


def retry_seconds(error):
    headers = getattr(error, "headers", None) or {}
    try:
        seconds = int(headers.get("Retry-After", headers.get("retry-after", 15)))
    except (ValueError, TypeError, OverflowError):
        return 15
    return seconds if 0 < seconds <= 2**31 - 1 else 15


def remaining_pause(cache):
    return cache.ttl(BACKOFF_KEY) if cache else 0


def _paused(seconds):
    return SpotifyException(429, -1, "Catalog paused", headers={"Retry-After": str(seconds)})


def catalog_call(fetch, *args, **kwargs):
    """Charge each provider page, never a cached value. Do not sleep in workers."""
    cache = current_app.extensions.get("cache") if has_app_context() else None
    if cache:
        try:
            remaining = remaining_pause(cache)
            if remaining:
                raise _paused(remaining)
            limit = current_app.config.get("CATALOG_REQUESTS_PER_MINUTE", 0)
            if limit > 0 and cache.increment(BUDGET_KEY, ttl=60) > limit:
                delay = max(1, cache.ttl(BUDGET_KEY))
                cache.extend_pause(BACKOFF_KEY, delay)
                logger.warning("event=catalog_pause reason=local_budget seconds=%s", delay)
                raise _paused(delay)
        except RedisError as error:
            # Losing coordination should not turn into a burst of live traffic.
            raise RequestException("Catalog budget unavailable") from error
    try:
        return fetch(*args, **kwargs)
    except SpotifyException as error:
        if error.http_status == 429 and cache:
            delay = retry_seconds(error)
            try:
                cache.extend_pause(BACKOFF_KEY, delay)
            except RedisError:
                logger.warning("event=catalog_pause_unavailable")
            logger.warning("event=catalog_pause reason=provider seconds=%s", delay)
        raise


def catalog_pages(client, page, *, max_pages):
    """Protect workers from repeated cursors and unexpectedly deep pagination."""
    seen = set()
    for _ in range(max_pages):
        if not page:
            return
        yield page
        cursor = page.get("next")
        if not cursor:
            return
        if cursor in seen or len(seen) + 1 >= max_pages:
            raise RequestException("Catalog pagination incomplete")
        seen.add(cursor)
        page = catalog_call(client.next, page)
