"""Refresh derived rating data after the database confirms a write."""

import logging

from flask import has_app_context
from requests import RequestException

from .home_public_data import invalidate_home_public_ranking
from .monthly_wrapped import wrapped_cache_prefix
from ..spotify_integration import spotify_personal_features_enabled
from ..utils.cache import (
    entity_state_cache_key,
    invalidate_after_write,
    invalidate_groups,
    invalidate_user_home_caches,
    invalidate_user_profile_caches,
    invalidate_mobile_entity_public_cache,
)
from ..utils.jobs import create_queue, enqueue_job, stable_job_id

logger = logging.getLogger(__name__)


def _invalidate_rating_caches(cache, entity_type, entity_id, user_id):
    if not cache:
        return
    invalidate_after_write(
        "rating change",
        # Only this entity's public summary and this viewer's private rating changed.
        lambda: invalidate_mobile_entity_public_cache(cache, entity_type, entity_id),
        lambda: cache.delete(entity_state_cache_key(user_id, entity_type, entity_id)),
        *([lambda: invalidate_home_public_ranking(cache)] if entity_type == "song" else []),
        # These aggregate views can depend on multiple entities/viewers.
        lambda: invalidate_groups(cache, f"charts:top_rated:v2:{entity_type}:", "activity:",
                                  f"comments:{entity_type}:{entity_id}:",
                                  wrapped_cache_prefix(user_id), f"taste_wall:{user_id}:"),
        lambda: invalidate_user_home_caches(cache, user_id),
        lambda: invalidate_user_profile_caches(cache, user_id),
    )


def _record_rating_signal(repos, user_id, entity_type, entity_id, rating, name=None, image=None, artist=None, action="rate"):
    try:
        repos.music_signals.create(
            user_id,
            "songbox",
            "rating",
            entity_type,
            entity_id=entity_id,
            spotify_id=entity_id,
            strength=max(0, min(1, (rating or 0) / 10)),
            metadata={"rating": rating, "name": name, "image": image, "artist": artist, "action": action},
        )
    except Exception:
        logger.exception("Failed to record rating music signal")


def _enqueue_taste_profile_recompute(redis_url, user):
    user_id = str(user.get("_id") or user.get("id"))
    user_email = user.get("email")
    if not user_email or not redis_url:
        return None
    try:
        queue = create_queue(redis_url, name="spotify")
        if not queue:
            return None
        return enqueue_job(
            queue,
            "src.jobs.taste_profile.recompute_taste_profile_job",
            user_email,
            job_id=stable_job_id("taste-profile", user_id),
            ttl=900,
            result_ttl=900,
            failure_ttl=86400,
            retry_intervals=[60, 180, 600],
        )
    except Exception:
        logger.warning("Taste profile recompute enqueue failed for %s", user_id, exc_info=True)
        return None


def refresh_rating_views(repos, cache, redis_url, user, entity_type, entity_id, rating, *, action, name=None, image=None, artist=None):
    user_id = user["_id"]
    _record_rating_signal(repos, user_id, entity_type, entity_id, rating, name, image, artist, action)
    _invalidate_rating_caches(cache, entity_type, entity_id, user_id)

    if not has_app_context() or spotify_personal_features_enabled():
        _enqueue_taste_profile_recompute(redis_url, user)
    try:
        summary = repos.ratings.summarize_entity(entity_type, entity_id)
    except RequestException:
        logger.warning("Rating saved; summary is temporarily unavailable", exc_info=True)
        return {}

    return {key: summary[key] for key in ("averageRating", "ratingCount", "ratingDistribution")}
