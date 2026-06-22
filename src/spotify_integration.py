# spotify_integration.py

import os
import spotipy
from spotipy.oauth2 import SpotifyOAuth
import time
import logging
from flask import current_app

from .security import decrypt_token, encrypt_token


logger = logging.getLogger(__name__)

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
        cache_path=None
    )

def get_valid_spotify_token(user_identity, users_repository):
    try:
        find_user = getattr(users_repository, "find_basic_by_identity", None) or getattr(users_repository, "find_basic_by_email", users_repository.find_by_email)
        user = find_user(user_identity)
        if not user:
            logger.error("Spotify user not found in database.")
            return None

        token_info = {
            'access_token': decrypt_token(current_app, user.get('spotify_access_token')),
            'refresh_token': decrypt_token(current_app, user.get('spotify_refresh_token')),
            'expires_at': user.get('spotify_token_expires_at')
        }

        if not token_info['access_token']:
            logger.error("Spotify access token not found for user.")
            return None

        if not token_info['expires_at'] or token_info['expires_at'] - int(time.time()) < 60:
            logger.info("Attempting to refresh Spotify token.")
            sp_oauth = create_spotify_oauth(user_email)
            try:
                token_info = sp_oauth.refresh_access_token(token_info['refresh_token'])
                users_repository.update_by_email(
                    user_email,
                    {'$set': {
                        'spotify_access_token': encrypt_token(current_app, token_info['access_token']),
                        'spotify_refresh_token': encrypt_token(current_app, token_info.get('refresh_token', token_info['refresh_token'])),
                        'spotify_token_expires_at': token_info['expires_at']
                    }}
                )
                logger.info("Spotify token refreshed.")
            except Exception as e:
                logger.error("Error refreshing Spotify token.")
                return None

        return token_info['access_token']

    except Exception:
        logger.exception("Error en get_valid_spotify_token")
        return None

def verify_entity_exists(entity_type, entity_id, sp):
    try:
        if entity_type == 'album':
            sp.album(entity_id)
        elif entity_type == 'artist':
            sp.artist(entity_id)
        elif entity_type == 'song':
            sp.track(entity_id)
        else:
            return False  # Tipo de entidad inválido
        return True  # Si no hay excepciones, la entidad existe
    except spotipy.exceptions.SpotifyException as e:
        logger.error("La entidad no existe en Spotify: %s", e)
        return False
