def run_spotify_import_job(user_id, filename, storage_path, mode="replace"):
    import logging

    from src.app import app
    from src.services.spotify_import import import_spotify_history
    from src.services.taste_profile import safe_recompute_taste_profile
    from src.spotify_integration import spotify_personal_features_enabled
    from src.utils.cache import invalidate_spotify_view_caches

    logger = logging.getLogger(__name__)

    with app.app_context():
        repos = app.extensions["repositories"]
        storage = app.extensions["supabase"]
        bucket = app.config["SPOTIFY_IMPORT_BUCKET"]
        cache = app.extensions.get("cache")
        try:
            if not spotify_personal_features_enabled():
                return {"skipped": True, "code": "spotify_personal_features_disabled"}
            with storage.download_storage_stream(bucket, storage_path, app.config["SPOTIFY_IMPORT_MAX_CONTENT_LENGTH"]) as stream:
                result = import_spotify_history(repos, user_id, filename=filename, file_bytes=stream, mode=mode)
        finally:
            try:
                storage.delete_storage(bucket, storage_path)
            except Exception:
                logger.exception("Could not delete temporary Spotify import file")
        email = None
        try:
            user = repos.users.find_basic_by_id(user_id)
            if user:
                email = user.get("email")
                safe_recompute_taste_profile(repos, user, logger)
        except Exception:
            logger.exception("Could not refresh taste profile after Spotify import")
        invalidate_spotify_view_caches(cache, user_id, email=email, operation="Spotify import job")
        return result
