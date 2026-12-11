import os
from threading import Lock

import spotipy
from flask import current_app
from spotipy.cache_handler import MemoryCacheHandler
from spotipy.oauth2 import SpotifyClientCredentials


_app_credentials_lock = Lock()
_app_credentials = None
_app_credentials_pair = None


def get_spotify_app_token():
    global _app_credentials, _app_credentials_pair
    client_id = os.getenv("SPOTIFY_CLIENT_ID")
    client_secret = os.getenv("SPOTIFY_CLIENT_SECRET")
    if not client_id or not client_secret:
        return None
    try:
        with _app_credentials_lock:
            pair = (client_id, client_secret)
            if _app_credentials is None or _app_credentials_pair != pair:
                _app_credentials = SpotifyClientCredentials(
                    client_id=client_id, client_secret=client_secret, requests_timeout=3, cache_handler=MemoryCacheHandler(),
                )
                _app_credentials_pair = pair
            return _app_credentials.get_access_token(as_dict=False)
    except Exception:
        current_app.logger.exception("Could not get Spotify app token")
        return None


def entity_card(row):
    metadata = row.get("metadata") or {}
    entity_type = row.get("entity_type")
    spotify_id = row.get("spotify_id")
    base = {
        "id": spotify_id,
        "entityId": spotify_id,
        "entityType": entity_type,
        "name": row.get("name"),
        "title": row.get("name"),
        "image": row.get("image"),
        "cover_image": row.get("image"),
        "artist": row.get("artist"),
        "artists": [part.strip() for part in (row.get("artist") or "").split(",") if part.strip()],
        "album": row.get("album"),
        "url": row.get("spotify_url"),
        "release_date": metadata.get("release_date"),
        "total_tracks": metadata.get("total_tracks"),
        "popularity": metadata.get("popularity", 0),
        "genres": metadata.get("genres", []),
    }
    if entity_type == "album":
        base.update(artist_ids=metadata.get("artist_ids") or [], type=metadata.get("albumType"))
    return base


def looks_like_raw_id(value):
    if not value or not isinstance(value, str):
        return True
    trimmed = value.strip()
    return len(trimmed) >= 18 and trimmed.replace("-", "").replace("_", "").isalnum()


def is_incomplete_entity(row, entity_type, entity_id):
    if not row:
        return True
    name = row.get("name")
    if not name or name == entity_id or looks_like_raw_id(name):
        return True
    if not row.get("image"):
        return True
    if entity_type in ("song", "album") and not row.get("artist"):
        return True
    return False


def spotify_image(images):
    return (images or [{}])[0].get("url")


def _album_track_payload(track):
    if not track or not track.get("id"):
        return None
    return {
        "id": track.get("id"),
        "name": track.get("name"),
        "duration_ms": track.get("duration_ms") or 0,
        "preview_url": track.get("preview_url"),
        "url": (track.get("external_urls") or {}).get("spotify"),
        "track_number": track.get("track_number"),
        "disc_number": track.get("disc_number", 1),
        "artists": [artist.get("name") for artist in (track.get("artists") or []) if artist.get("name")],
        "artist_ids": [artist.get("id") for artist in (track.get("artists") or []) if artist.get("id")],
    }


def _spotify_album_tracks(sp, album):
    tracks = []
    page = (album or {}).get("tracks") or {}
    while page:
        for track in page.get("items", []) or []:
            payload = _album_track_payload(track)
            if payload:
                tracks.append(payload)
        if not page.get("next"):
            break
        page = sp.next(page)
    return tracks


def _resolved_entity(repos, entity_type, entity_id, name, image=None, artist=None, album=None,
                     spotify_url=None, metadata=None, *, persist=False):
    if not persist:
        return {
            "entity_type": entity_type, "spotify_id": entity_id, "name": name or entity_id,
            "image": image, "artist": artist, "album": album,
            "spotify_url": spotify_url, "metadata": metadata or {},
        }
    return repos.music_entities.upsert(
        entity_type,
        entity_id,
        name or entity_id,
        image=image,
        artist=artist,
        album=album,
        spotify_url=spotify_url,
        metadata=metadata or {},
    )


def _read_market_entity(fetch, entity_id, market):
    if not market:
        return fetch(entity_id)
    try:
        return fetch(entity_id, market=market)
    except spotipy.exceptions.SpotifyException as error:
        if error.http_status != 404:
            raise
        # A title outside this market can still supply metadata for existing reviews.
        row = dict(fetch(entity_id))
        row["is_playable"] = False
        return row


def resolve_music_entity(repos, entity_type, entity_id, access_token=None, existing=None, timeout=3, *, persist=False, market=None):
    """Return a complete music entity row when possible, without persisting provider reads by default.
    This is intentionally lazy: only incomplete rows trigger Spotify lookups.
    """
    row = existing if existing is not None else repos.music_entities.find(entity_type, entity_id)
    if not is_incomplete_entity(row, entity_type, entity_id):
        return row
    if not access_token:
        return row

    try:
        sp = spotipy.Spotify(auth=access_token, requests_timeout=timeout, retries=0, status_retries=0)
        metadata = (row or {}).get("metadata") or {}

        if entity_type == "song":
            track = _read_market_entity(sp.track, entity_id, market)
            album = track.get("album") or {}
            artists = track.get("artists") or []
            artist_names = [artist.get("name") for artist in artists if artist.get("name")]
            metadata.update({
                "spotifyId": entity_id,
                "duration_ms": track.get("duration_ms"),
                "durationMs": track.get("duration_ms"),
                "popularity": track.get("popularity"),
                "preview_url": track.get("preview_url"),
                "playback_available": (
                    track.get("is_playable") if isinstance(track.get("is_playable"), bool)
                    else False if (track.get("restrictions") or {}).get("reason") == "market" else None
                ),
                "artist_ids": [artist.get("id") for artist in artists if artist.get("id")],
                "album_id": album.get("id"),
                "release_date": album.get("release_date"),
            })
            return _resolved_entity(
                repos,
                entity_type,
                entity_id,
                track.get("name"),
                image=spotify_image(album.get("images")),
                artist=", ".join(artist_names),
                album=album.get("name"),
                spotify_url=(track.get("external_urls") or {}).get("spotify"),
                metadata=metadata,
                persist=persist,
            )
        elif entity_type == "album":
            album = _read_market_entity(sp.album, entity_id, market)
            artists = album.get("artists") or []
            artist_names = [artist.get("name") for artist in artists if artist.get("name")]
            tracks = _spotify_album_tracks(sp, album)
            metadata.update({
                "spotifyId": entity_id,
                "total_tracks": album.get("total_tracks"),
                "totalTracks": album.get("total_tracks"),
                "release_date": album.get("release_date"),
                "albumType": album.get("album_type"),
                "artist_ids": [artist.get("id") for artist in artists if artist.get("id")],
                "tracks": tracks,
            })
            return _resolved_entity(
                repos,
                entity_type,
                entity_id,
                album.get("name"),
                image=spotify_image(album.get("images")),
                artist=", ".join(artist_names),
                spotify_url=(album.get("external_urls") or {}).get("spotify"),
                metadata=metadata,
                persist=persist,
            )
        elif entity_type == "artist":
            artist = sp.artist(entity_id)
            metadata.update({
                "spotifyId": entity_id,
                "popularity": artist.get("popularity"),
                "followers": (artist.get("followers") or {}).get("total"),
                "genres": artist.get("genres", []),
            })
            return _resolved_entity(
                repos,
                entity_type,
                entity_id,
                artist.get("name"),
                image=spotify_image(artist.get("images")),
                spotify_url=(artist.get("external_urls") or {}).get("spotify"),
                metadata=metadata,
                persist=persist,
            )
    except Exception:
        current_app.logger.debug("Entity resolution failed for %s:%s", entity_type, entity_id, exc_info=True)
    return row


def ensure_album_tracks(repos, row, entity_id, access_token, timeout=6, *, persist=False, market=None):
    metadata = (row or {}).get("metadata") or {}
    total_tracks = metadata.get("total_tracks") or metadata.get("totalTracks") or 0
    tracks = metadata.get("tracks") or []
    if tracks and (not total_tracks or len(tracks) >= int(total_tracks)):
        return row
    if not access_token:
        return row
    try:
        sp = spotipy.Spotify(auth=access_token, requests_timeout=timeout, retries=0, status_retries=0)
        album = _read_market_entity(sp.album, entity_id, market)
        artists = album.get("artists") or []
        artist_names = [artist.get("name") for artist in artists if artist.get("name")]
        metadata.update({
            "spotifyId": entity_id,
            "total_tracks": album.get("total_tracks"),
            "totalTracks": album.get("total_tracks"),
            "release_date": album.get("release_date"),
            "albumType": album.get("album_type"),
            "artist_ids": [artist.get("id") for artist in artists if artist.get("id")],
            "tracks": _spotify_album_tracks(sp, album),
        })
        return _resolved_entity(
            repos,
            "album",
            entity_id,
            album.get("name"),
            image=spotify_image(album.get("images")),
            artist=", ".join(artist_names),
            spotify_url=(album.get("external_urls") or {}).get("spotify"),
            metadata=metadata,
            persist=persist,
        )
    except Exception:
        current_app.logger.debug("Album track enrichment failed for %s", entity_id, exc_info=True)
        return row


def is_displayable_card(card):
    name = card.get("name") or card.get("title")
    return bool(name and not looks_like_raw_id(name))
