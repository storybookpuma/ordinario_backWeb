import logging

import spotipy

from .music_catalog import spotify_image

logger = logging.getLogger(__name__)
SEARCH_PAGE_SIZE = 10
SEARCH_PAGES = 3


def _album_card(album):
    artists = album.get("artists") or []
    image = spotify_image(album.get("images"))
    return {
        "id": album.get("id"),
        "entityType": "album",
        "name": album.get("name"),
        "title": album.get("name"),
        "artist": ", ".join(artist["name"] for artist in artists if artist.get("name")),
        "artists": [artist["name"] for artist in artists if artist.get("name")],
        "artist_ids": [artist["id"] for artist in artists if artist.get("id")],
        "image": image,
        "cover_image": image,
        "url": (album.get("external_urls") or {}).get("spotify"),
        "type": album.get("album_type"),
        "release_date": album.get("release_date"),
        "total_tracks": album.get("total_tracks"),
    }


def _new_albums(client, market):
    albums = []
    for offset in range(0, SEARCH_PAGE_SIZE * SEARCH_PAGES, SEARCH_PAGE_SIZE):
        try:
            payload = client.search(q="tag:new", type="album", limit=SEARCH_PAGE_SIZE, offset=offset, market=market)
            page = payload.get("albums") or {}
            albums.extend(_album_card(album) for album in (page.get("items") or []) if album)
            if not page.get("next"):
                break
        except Exception as error:
            logger.warning("Spotify release search failed (status=%s)", getattr(error, "http_status", None))
            break
    return albums


def _artist_card(artist):
    return {
        "id": artist.get("id"),
        "entityType": "artist",
        "name": artist.get("name"),
        "image": spotify_image(artist.get("images")),
        "url": (artist.get("external_urls") or {}).get("spotify"),
        "popularity": artist.get("popularity", 0),
        "genres": artist.get("genres") or [],
    }


def _track_card(track):
    album = track.get("album") or {}
    artists = [artist["name"] for artist in track.get("artists", []) if artist.get("name")]
    image = spotify_image(album.get("images"))
    return {
        "id": track.get("id"),
        "entityType": "song",
        "name": track.get("name"),
        "title": track.get("name"),
        "artist": ", ".join(artists),
        "artists": artists,
        "album": album.get("name"),
        "image": image,
        "cover_image": image,
        "url": (track.get("external_urls") or {}).get("spotify"),
    }


def fetch_spotify_home(token, *, signed_in):
    if not token:
        return {}

    client = spotipy.Spotify(auth=token, requests_timeout=3, retries=0, status_retries=0)
    payload = {"albums": _new_albums(client, market=None if signed_in else "US")}
    if not signed_in:
        return payload

    try:
        artists = client.current_user_top_artists(limit=40, time_range="short_term").get("items") or []
        payload["artists"] = [_artist_card(artist) for artist in artists if artist]
    except Exception as error:
        logger.warning("Spotify top artists failed (status=%s)", getattr(error, "http_status", None))

    try:
        plays = client.current_user_recently_played(limit=25).get("items") or []
        payload["recentlyListened"] = [
            {**_track_card(item["track"]), "playedAt": item.get("played_at")}
            for item in plays if item and item.get("track") and not item["track"].get("is_local")
        ]
    except Exception as error:
        logger.warning("Spotify recently played failed (status=%s)", getattr(error, "http_status", None))
    return payload
