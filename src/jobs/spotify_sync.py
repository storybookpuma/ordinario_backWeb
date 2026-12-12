def run_spotify_sync_job(user_identity, force=False):
    from src.app import app
    from src.blueprints.spotify_data import perform_spotify_sync

    with app.app_context():
        if not app.config.get("SPOTIFY_PERSONAL_FEATURES"):
            return {"skipped": True, "code": "spotify_personal_features_disabled"}
        repos = app.extensions["repositories"]
        cache = app.extensions.get("cache")
        return perform_spotify_sync(repos, user_identity, cache=cache, force=force)
