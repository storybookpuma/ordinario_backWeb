import json
import logging
import math
import threading
import time
from collections.abc import Callable
from datetime import date, datetime
from uuid import uuid4

from redis.exceptions import LockError, RedisError

try:
    import redis
except ImportError:  # pragma: no cover - optional production dependency
    redis = None

logger = logging.getLogger(__name__)
MOBILE_CACHE_VERSION = "v9"
MOBILE_HOME_CACHE_VERSION = "v14"


class CacheBuildBusy(TimeoutError):
    """A different process is still filling a public read."""


def scoped_key(cache, prefix, suffix):
    """Capture a revision before reading/building. A late writer cannot revive old data."""
    if isinstance(cache, RedisCache):
        return f"{prefix}rev:{cache.revision(prefix)}:{suffix}"
    return f"{prefix}{suffix}"


def invalidate_groups(cache, *prefixes):
    """Retire whole families in one Redis round trip. Old keys expire at their original TTL."""
    if isinstance(cache, RedisCache):
        cache.client.delete(*(cache.revision_key(prefix) for prefix in prefixes))
    else:
        for prefix in prefixes:
            cache.delete_prefix(prefix)


def get_or_build(cache, key, build, *, ttl, wait_seconds=1.0):
    """Share a cold public read. The loader returns (value, cacheable)."""
    if not cache:
        return build()[0]
    cached = cache.get(key)
    if cached is not None:
        return cached
    release = None
    try:
        if isinstance(cache, RedisCache):
            deadline = time.monotonic() + wait_seconds
            delay = 0.015
            while True:
                release = cache.acquire_build_lock(key, wait_seconds=0, lease_seconds=25)
                if release is not None:
                    cached = cache.get(key)
                    if cached is not None:
                        return cached
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise CacheBuildBusy
                time.sleep(min(remaining, delay))
                delay = min(0.15, delay * 2)
                cached = cache.get(key)
                if cached is not None:
                    return cached
        result, cacheable = build()
        if cacheable:
            cache.set(key, result, ttl=ttl)
        return result
    finally:
        if release:
            release()


def mobile_entity_public_cache_key(entity_type, entity_id, market=None, *, cache=None):
    base = f"mobile:entity_public:v11:{entity_type}:{entity_id}"
    if isinstance(cache, RedisCache):
        return scoped_key(cache, f"{base}:", market or "default")
    return f"{base}:market:{market}" if market else base


def invalidate_mobile_entity_public_cache(cache, entity_type, entity_id):
    base = mobile_entity_public_cache_key(entity_type, entity_id)
    if isinstance(cache, RedisCache):
        invalidate_groups(cache, f"{base}:")
        return
    cache.delete(base)
    if hasattr(cache, "delete_prefix"):
        cache.delete_prefix(f"{base}:market:")


def mobile_home_cache_key(user_id, market="MX", *, cache=None):
    return scoped_key(cache, f"mobile:home:{MOBILE_HOME_CACHE_VERSION}:{user_id}:", market)


def _json_default(obj):
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


class TimedCache:
    """Simple in-memory cache with TTL."""

    def __init__(self, default_ttl=300):
        self._store = {}
        self._lock = threading.RLock()
        self.default_ttl = default_ttl

    def get(self, key):
        entry = self._store.get(key)
        if entry is None:
            return None
        if time.time() > entry["expires_at"]:
            self._store.pop(key, None)
            return None
        return entry["value"]

    def set(self, key, value, ttl=None):
        self._store[key] = {
            "value": value,
            "expires_at": time.time() + (ttl or self.default_ttl),
        }

    def get_many(self, keys):
        return {key: value for key in keys if (value := self.get(key)) is not None}

    def ttl(self, key):
        with self._lock:
            entry = self._store.get(key)
            return max(0, math.ceil(entry["expires_at"] - time.time())) if entry else 0

    def extend_pause(self, key, seconds):
        with self._lock:
            if self.ttl(key) <= seconds:
                self.set(key, True, ttl=seconds)

    def set_many(self, values, ttl=None):
        for key, value in values.items():
            self.set(key, value, ttl=ttl)

    def delete(self, key):
        self._store.pop(key, None)

    def pop(self, key):
        with self._lock:
            value = self.get(key)
            self.delete(key)
            return value

    def delete_prefix(self, prefix):
        keys_to_remove = [k for k in self._store if k.startswith(prefix)]
        for k in keys_to_remove:
            self._store.pop(k, None)

    def increment(self, key, ttl=None):
        with self._lock:
            now = time.time()
            entry = self._store.get(key)
            if entry is None or now > entry["expires_at"]:
                self._store[key] = {"value": 1, "expires_at": now + (ttl or self.default_ttl)}
                return 1
            entry["value"] = int(entry["value"]) + 1
            return entry["value"]

    def clear(self):
        self._store.clear()


class RedisCache:
    """Redis-backed cache with the same API as TimedCache."""

    def __init__(self, redis_url, default_ttl=300, key_prefix="songbox"):
        if redis is None:
            raise RuntimeError("redis package is not installed")
        self.client = redis.Redis.from_url(redis_url, socket_timeout=2, socket_connect_timeout=2)
        self.default_ttl = default_ttl
        self.key_prefix = key_prefix.rstrip(":")
        self.client.ping()

    def _key(self, key):
        return f"{self.key_prefix}:{key}"

    def revision_key(self, prefix):
        # Keep markers inside the family so account deletion also sweeps them.
        return self._key(f"{prefix}revision")

    def revision(self, prefix):
        key = self.revision_key(prefix)
        # Resolve or create in one round trip. A missing or expired marker
        # must never resurrect a previous generation.
        current = self.client.eval(
            "local v = redis.call('GET', KEYS[1]); if v then return v end; "
            "redis.call('SET', KEYS[1], ARGV[1], 'EX', 3600); return ARGV[1]",
            1, key, uuid4().hex,
        )
        return current.decode("ascii")

    def ttl(self, key):
        return max(0, math.ceil(self.client.pttl(self._key(key)) / 1000))

    def extend_pause(self, key, seconds):
        # Concurrent provider responses must never shorten a longer pause.
        self.client.eval(
            "if redis.call('PTTL', KEYS[1]) < tonumber(ARGV[1])*1000 then "
            "redis.call('SET', KEYS[1], 'true', 'EX', ARGV[1]) end; return 1",
            1, self._key(key), seconds,
        )

    def acquire_build_lock(self, key, *, wait_seconds, lease_seconds):
        """Coordinate cache fills across web processes, without locking writes."""
        lock = self.client.lock(
            self._key(f"build_lock:{key}"), timeout=lease_seconds,
            blocking_timeout=wait_seconds, sleep=0.035,
        )
        if not lock.acquire():
            return None

        def release():
            try:
                lock.release()
            except LockError:
                # This owner cannot release a lock that expired or changed owners.
                pass
            except RedisError:
                logger.warning("Cache build lock could not be released; it will expire", exc_info=True)

        return release

    def get(self, key):
        value = self.client.get(self._key(key))
        if value is None:
            return None
        return json.loads(value)

    def set(self, key, value, ttl=None):
        self.client.setex(self._key(key), ttl or self.default_ttl, json.dumps(value, default=_json_default).encode("utf-8"))

    def get_many(self, keys):
        if not keys:
            return {}
        values = self.client.mget([self._key(key) for key in keys])
        return {key: json.loads(value) for key, value in zip(keys, values, strict=True) if value is not None}

    def set_many(self, values, ttl=None):
        if not values:
            return
        with self.client.pipeline(transaction=False) as batch:
            for key, value in values.items():
                batch.setex(self._key(key), ttl or self.default_ttl, json.dumps(value, default=_json_default))
            batch.execute()

    def delete(self, key):
        self.client.delete(self._key(key))

    def pop(self, key):
        value = self.client.getdel(self._key(key))
        return json.loads(value) if value is not None else None

    def delete_prefix(self, prefix):
        literal = self._key(prefix)
        pattern = "".join("\\" + ch if ch in "\\*?[]" else ch for ch in literal) + "*"
        batch = []
        for key in self.client.scan_iter(match=pattern, count=100):
            batch.append(key)
            if len(batch) >= 100:
                self.client.unlink(*batch)
                batch = []
        if batch:
            self.client.unlink(*batch)

    def increment(self, key, ttl=None):
        redis_key = self._key(key)
        return int(self.client.eval(
            "local n = redis.call('INCR', KEYS[1]); "
            "if n == 1 then redis.call('EXPIRE', KEYS[1], ARGV[1]) end; return n",
            1, redis_key, ttl or self.default_ttl,
        ))

    def clear(self):
        self.delete_prefix("")


def create_cache(redis_url=None, default_ttl=300, require_redis=False):
    if redis_url:
        try:
            return RedisCache(redis_url, default_ttl=default_ttl)
        except Exception as error:
            if require_redis:
                raise RuntimeError("Redis is required for production cache and JWT revocation") from error
            logger.exception("Redis cache unavailable; falling back to in-memory cache")
    if require_redis:
        raise RuntimeError("REDIS_URL is required for production cache and JWT revocation")
    return TimedCache(default_ttl=default_ttl)


def entity_state_cache_key(user_id: str, entity_type: str, entity_id: str) -> str:
    return f"entity_state:v2:{user_id}:{entity_type}:{entity_id}"


def invalidate_after_write(operation: str, *callbacks: Callable[[], None]) -> None:
    """A cache outage must not turn an already-committed write into an HTTP error."""
    for callback in callbacks:
        try:
            callback()
        except RedisError:
            logger.warning("Cache invalidation failed after %s", operation, exc_info=True)



def invalidate_user_session_caches(cache, *, email=None, user_id=None):
    if not cache:
        return
    for identity in (email, user_id):
        if identity:
            cache.delete(f"session_user:{identity}")
            cache.delete(f"basic_user:{identity}")


def invalidate_user_home_caches(cache, user_id):
    """Drop per-user home payloads (/mobile/home)."""
    if not cache or not user_id:
        return
    prefix = f"mobile:home:{MOBILE_HOME_CACHE_VERSION}:{user_id}:"
    invalidate_groups(cache, prefix)


def invalidate_user_profile_caches(cache, user_id):
    if not cache or not user_id:
        return
    cache.delete(f"mobile:profile:{MOBILE_CACHE_VERSION}:{user_id}")
    invalidate_groups(cache, f"badges:{user_id}:")



def invalidate_spotify_view_caches(cache, user_id, *, email=None, operation="Spotify change"):
    """Evict per-user views after persisted changes, not external tokens or locks."""
    if not cache or not user_id:
        return
    invalidate_after_write(
        operation,
        lambda: invalidate_user_session_caches(cache, email=email, user_id=user_id),
        lambda: invalidate_user_home_caches(cache, user_id),
        lambda: invalidate_user_profile_caches(cache, user_id),
        lambda: cache.delete(f"badges:{user_id}"),
        lambda: cache.delete(f"premium_dashboard:{user_id}"),
        lambda: cache.delete(f"premium_taste_profile:{user_id}"),
        lambda: cache.delete_prefix(f"mobile:premium:{MOBILE_CACHE_VERSION}:{user_id}:"),
        lambda: invalidate_groups(cache, f"taste_wall:{user_id}:"),
    )
