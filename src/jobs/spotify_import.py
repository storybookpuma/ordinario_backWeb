def run_spotify_import_job(user_id, filename, storage_path, mode="replace"):
    from src.app import app
    from src.services.spotify_import import import_spotify_history
    from src.blueprints.spotify_data import _invalidate_premium_caches, safe_recompute_taste_profile
    import logging

    logger = logging.getLogger(__name__)

    with app.app_context():
        repos = app.extensions["repositories"]
        storage = app.extensions["supabase"]
        bucket = app.config["SPOTIFY_IMPORT_BUCKET"]
        cache = app.extensions.get("cache")
        try:
            with storage.download_storage_stream(bucket, storage_path, app.config["SPOTIFY_IMPORT_MAX_CONTENT_LENGTH"]) as stream:
                result = import_spotify_history(repos, user_id, filename=filename, file_bytes=stream, mode=mode)
        finally:
            try:
                storage.delete_storage(bucket, storage_path)
            except Exception:
                logger.exception("Could not delete temporary Spotify import file")
        try:
            if cache:
                cache.delete_prefix(f"taste_wall:{user_id}:")
            _invalidate_premium_caches(user_id)
            user = repos.users.find_basic_by_id(user_id)
            if user:
                safe_recompute_taste_profile(repos, user, logger)
        except Exception:
            logger.exception("Could not refresh caches after Spotify import")
        return result
