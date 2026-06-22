def run_spotify_import_job(user_id, filename, file_bytes, mode="replace"):
    from src.app import app
    from src.services.spotify_import import import_spotify_history
    from src.blueprints.spotify_data import _invalidate_premium_caches, safe_recompute_taste_profile
    import logging

    logger = logging.getLogger(__name__)

    with app.app_context():
        repos = app.extensions["repositories"]
        cache = app.extensions.get("cache")
        result = import_spotify_history(
            repos,
            user_id,
            filename=filename,
            file_bytes=file_bytes,
            mode=mode,
        )
        if cache:
            cache.delete_prefix(f"taste_wall:{user_id}:")
        _invalidate_premium_caches(user_id)
        safe_recompute_taste_profile(repos, {"_id": user_id}, logger)
        return result
