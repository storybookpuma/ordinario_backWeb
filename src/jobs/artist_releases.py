from src.services.artist_releases import artist_releases_from_spotify
from src.services.music_catalog import get_spotify_app_token
from src.utils.cache import MOBILE_CACHE_VERSION, invalidate_mobile_entity_public_cache


def refresh_artist_releases(artist_id, max_items=100, force=False):
    from src.app import app

    with app.app_context():
        if not app.config.get("SPOTIFY_PERSONAL_FEATURES", True):
            return {"artistId": artist_id, "refreshed": False, "reason": "persistent_catalog_disabled"}
        repos = app.extensions["repositories"]
        cache = app.extensions.get("cache")
        if getattr(repos, "artist_releases", None) and not repos.artist_releases.should_refresh(artist_id, force=force):
            return {"artistId": artist_id, "refreshed": False, "reason": "fresh"}

        if getattr(repos, "artist_releases", None):
            repos.artist_releases.mark_refresh_started(artist_id)

        access_token = get_spotify_app_token()
        if not access_token:
            if getattr(repos, "artist_releases", None):
                repos.artist_releases.mark_refresh_failed(artist_id, "missing_spotify_app_token")
            return {"artistId": artist_id, "refreshed": False, "reason": "missing_spotify_app_token"}

        try:
            albums, singles = artist_releases_from_spotify(repos, artist_id, access_token, max_items=max_items)
            if getattr(repos, "artist_releases", None):
                repos.artist_releases.mark_refresh_completed(artist_id, len(albums), len(singles))
            if cache:
                invalidate_mobile_entity_public_cache(cache, "artist", artist_id)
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
