def refresh_artist_releases(artist_id, max_items=100, force=False):
    from src.app import app
    from src.blueprints.mobile import MOBILE_CACHE_VERSION, _artist_releases_from_spotify, _spotify_app_token

    with app.app_context():
        repos = app.extensions["repositories"]
        cache = app.extensions.get("cache")
        if getattr(repos, "artist_releases", None) and not repos.artist_releases.should_refresh(artist_id, force=force):
            return {"artistId": artist_id, "refreshed": False, "reason": "fresh"}

        if getattr(repos, "artist_releases", None):
            repos.artist_releases.mark_refresh_started(artist_id)

        access_token = _spotify_app_token()
        if not access_token:
            if getattr(repos, "artist_releases", None):
                repos.artist_releases.mark_refresh_failed(artist_id, "missing_spotify_app_token")
            return {"artistId": artist_id, "refreshed": False, "reason": "missing_spotify_app_token"}

        try:
            albums, singles = _artist_releases_from_spotify(repos, artist_id, access_token, max_items=max_items)
            if getattr(repos, "artist_releases", None):
                repos.artist_releases.mark_refresh_completed(artist_id, len(albums), len(singles))
            if cache:
                cache.delete(f"mobile:entity_public:{MOBILE_CACHE_VERSION}:artist:{artist_id}")
                cache.delete_prefix(f"mobile:artist_releases:{MOBILE_CACHE_VERSION}:{artist_id}:")
            return {
                "artistId": artist_id,
                "refreshed": True,
                "albums": len(albums),
                "singles": len(singles),
            }
        except Exception as error:
            if getattr(repos, "artist_releases", None):
                repos.artist_releases.mark_refresh_failed(artist_id, error)
            raise
