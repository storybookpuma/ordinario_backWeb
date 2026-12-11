def recompute_taste_profile_job(user_email):
    from src.app import app
    from src.spotify_integration import spotify_personal_features_enabled
    from src.services.taste_profile import safe_recompute_taste_profile

    with app.app_context():
        if not spotify_personal_features_enabled():
            return {"status": "skipped", "reason": "spotify_personal_features_disabled"}
        repos = app.extensions["repositories"]
        user = repos.users.find_by_email(user_email)
        if not user:
            return {"status": "skipped", "reason": "user_not_found"}
        safe_recompute_taste_profile(repos, user, app.logger)
        return {"status": "ok", "user_id": str(user.get("_id") or user.get("id"))}
