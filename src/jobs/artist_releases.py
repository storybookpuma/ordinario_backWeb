def refresh_artist_releases(artist_id, max_items=100):
    from src.app import app
    from src.blueprints.mobile import MOBILE_CACHE_VERSION, _artist_releases_from_spotify, _spotify_app_token

    with app.app_context():
        repos = app.extensions["repositories"]
        cache = app.extensions.get("cache")
        access_token = _spotify_app_token()
        if not access_token:
            return {"artistId": artist_id, "refreshed": False, "reason": "missing_spotify_app_token"}

        albums, singles = _artist_releases_from_spotify(repos, artist_id, access_token, max_items=max_items)
        if cache:
            cache.delete(f"mobile:entity_public:{MOBILE_CACHE_VERSION}:artist:{artist_id}")
            cache.delete_prefix(f"mobile:artist_releases:{MOBILE_CACHE_VERSION}:{artist_id}:")
        return {
            "artistId": artist_id,
            "refreshed": True,
            "albums": len(albums),
            "singles": len(singles),
        }
