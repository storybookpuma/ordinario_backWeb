"""Short-lived Home inputs that never depend on a viewer or provider token."""

import logging
import time
from uuid import uuid4

from redis.exceptions import RedisError

from ..utils.perf import log_perf
from .community_ranking import build_community_ranking


logger = logging.getLogger(__name__)
HOME_PUBLIC_TTL = 30
_RANKING_GENERATION = "home:public-ranking-generation:v1"


def invalidate_home_public_ranking(cache):
    # Older builds can write only into their previous namespace. The marker
    # outlives every former snapshot; UUIDs do not collide across cache resets.
    cache.set(_RANKING_GENERATION, uuid4().hex, ttl=120)


def _build_public_inputs(repos):
    rows = {
        entity_type: repos.music_entities.recent_by_type(entity_type, limit=80)
        for entity_type in ("album", "artist")
    }
    try:
        ranking = build_community_ranking(repos, "song", 10, include_unlabeled=False)
        return {**rows, "ranking": ranking, "ranking_unavailable": False}
    except Exception:
        # The endpoint still presents a truthful degraded state and retries soon.
        logger.warning("Home could not load community rankings", exc_info=True)
        return {**rows, "ranking": [], "ranking_unavailable": True}


def get_home_public_inputs(repos, cache):
    """Return shared DB-only inputs and their age, without changing the feed contract."""
    release = None
    key = None
    may_store = False
    try:
        if cache:
            try:
                revision = cache.get(_RANKING_GENERATION) or "initial"
                key = f"home:public-inputs:v1:{revision}"
                acquire = getattr(cache, "acquire_build_lock", None)
                deadline = time.monotonic() + 0.16
                while True:
                    cached = cache.get(key)
                    now = time.time()
                    if cached:
                        age = max(0, now - cached["built_at"])
                        if age < HOME_PUBLIC_TTL:
                            log_perf("home_public_inputs", cache_hit=True)
                            return cached["inputs"], age
                    if not acquire:
                        may_store = True
                        break
                    release = acquire(key, wait_seconds=0, lease_seconds=12)
                    if release:
                        may_store = True
                        # A previous owner can publish after our first get.
                        cached = cache.get(key)
                        if cached:
                            age = max(0, time.time() - cached["built_at"])
                            if age < HOME_PUBLIC_TTL:
                                log_perf("home_public_inputs", cache_hit=True)
                                return cached["inputs"], age
                        break
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    time.sleep(min(0.02, remaining))
            except RedisError:
                may_store = False

        built_at = time.time()
        inputs = _build_public_inputs(repos)
        age = max(0, time.time() - built_at)
        if may_store and not inputs["ranking_unavailable"] and age < HOME_PUBLIC_TTL - 1:
            try:
                cache.set(key, {"built_at": built_at, "inputs": inputs}, ttl=int(HOME_PUBLIC_TTL - age))
            except RedisError:
                pass
        log_perf("home_public_inputs", cache_hit=False, ranking_unavailable=inputs["ranking_unavailable"])
        return inputs, age
    finally:
        if release is not None:
            release()
