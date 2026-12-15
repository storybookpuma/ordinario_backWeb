import logging

from ..utils.jobs import SPOTIFY_SHORT_QUEUE, create_queue, enqueue_job, stable_job_id

logger = logging.getLogger(__name__)


def enqueue_taste_profile_recompute(redis_url, user):
    user_id = str(user.get("_id") or user.get("id"))
    user_email = user.get("email")
    if not user_email or not redis_url:
        return None
    try:
        queue = create_queue(redis_url, name=SPOTIFY_SHORT_QUEUE)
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


def recompute_taste_profile_job(user_email):
    from src.app import app
    from src.services.taste_profile import safe_recompute_taste_profile
    from src.spotify_integration import spotify_personal_features_enabled

    with app.app_context():
        if not spotify_personal_features_enabled():
            return {"status": "skipped", "reason": "spotify_personal_features_disabled"}
        repos = app.extensions["repositories"]
        user = repos.users.find_by_email(user_email)
        if not user:
            return {"status": "skipped", "reason": "user_not_found"}
        safe_recompute_taste_profile(repos, user, app.logger)
        return {"status": "ok", "user_id": str(user.get("_id") or user.get("id"))}
