# spotify_integration.py

import logging
import os
import time
from datetime import timedelta

from flask import current_app, request
from spotipy.cache_handler import MemoryCacheHandler
from spotipy.oauth2 import SpotifyOAuth

from .security import decrypt_token, encrypt_token
from .utils.dates import parse_datetime

logger = logging.getLogger(__name__)


def parse_personal_features(value):
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


def spotify_personal_features_enabled():
    return parse_personal_features(current_app.config.get("SPOTIFY_PERSONAL_FEATURES", True))


def next_spotify_sync_at(user):
    last_sync = parse_datetime(user.get("last_spotify_sync_at"))
    return last_sync + timedelta(hours=24) if last_sync else None


def get_spotify_redirect_uri():
    configured = os.getenv("SPOTIFY_REDIRECT_URI")
    if configured:
        return configured
    if current_app.config["IS_PRODUCTION"]:
        raise RuntimeError("SPOTIFY_REDIRECT_URI is required in production")
    return f"{request.host_url.rstrip('/')}/callback"


def create_spotify_oauth(user_email, redirect_uri=None):
    client_id = os.getenv("SPOTIFY_CLIENT_ID")
    client_secret = os.getenv("SPOTIFY_CLIENT_SECRET")
    redirect_uri = redirect_uri or os.getenv("SPOTIFY_REDIRECT_URI")

    if not client_id or not client_secret or not redirect_uri:
        raise RuntimeError(
            "SPOTIFY_CLIENT_ID, SPOTIFY_CLIENT_SECRET and SPOTIFY_REDIRECT_URI are required."
        )

    return SpotifyOAuth(
        client_id=client_id,
        client_secret=client_secret,
        redirect_uri=redirect_uri,
        scope="user-read-email user-read-private user-top-read user-read-recently-played user-read-currently-playing user-read-playback-state user-library-read user-follow-read",
        cache_handler=MemoryCacheHandler(),
    )

def get_valid_spotify_token(user_identity, users_repository):
    if not spotify_personal_features_enabled():
        return None
    try:
        user = users_repository.find_basic_by_identity(user_identity)
        if not user:
            logger.error("Spotify user not found in database.")
            return None

        token_info = {
            'access_token': decrypt_token(current_app, user.get('spotify_access_token')),
            'refresh_token': decrypt_token(current_app, user.get('spotify_refresh_token')),
            'expires_at': user.get('spotify_token_expires_at')
        }

        if not token_info['access_token']:
            return None

        if not token_info['expires_at'] or token_info['expires_at'] - int(time.time()) < 60:
            logger.info("Attempting to refresh Spotify token.")
            sp_oauth = create_spotify_oauth(user['email'])
            try:
                if not token_info['refresh_token']:
                    return None
                refreshed = sp_oauth.refresh_access_token(token_info['refresh_token'])
                users_repository.update_by_id(user['_id'], {
                    'spotify_access_token': encrypt_token(current_app, refreshed['access_token']),
                    'spotify_refresh_token': encrypt_token(current_app, refreshed.get('refresh_token') or token_info['refresh_token']),
                    'spotify_token_expires_at': refreshed['expires_at'],
                })
                logger.info("Spotify token refreshed.")
                return refreshed['access_token']
            except Exception:
                logger.exception("Error refreshing Spotify token.")
                return None

        return token_info['access_token']

    except Exception:
        logger.exception("Error en get_valid_spotify_token")
        return None
