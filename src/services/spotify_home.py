import logging

import spotipy

from requests import RequestException

from .music_catalog import spotify_image

logger = logging.getLogger(__name__)
SEARCH_PAGE_SIZE = 10
SEARCH_PAGES = 3


def spotify_album_card(album):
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
        "artistRefs": [
            {"id": artist["id"], "name": artist["name"], "url": (artist.get("external_urls") or {}).get("spotify")}
            for artist in artists if artist.get("id") and artist.get("name")
        ],
        "image": image,
        "cover_image": image,
        "url": (album.get("external_urls") or {}).get("spotify"),
        "type": album.get("album_type"),
        "release_date": album.get("release_date"),
        "total_tracks": album.get("total_tracks"),
    }


def _new_albums(client, market):
    albums = {}
    status = "available"
    retry_after = None
    for offset in range(0, SEARCH_PAGE_SIZE * SEARCH_PAGES, SEARCH_PAGE_SIZE):
        try:
            payload = client.search(q="tag:new", type="album", limit=SEARCH_PAGE_SIZE, offset=offset, market=market)
            page = payload.get("albums") or {}
            for album in page.get("items") or []:
                if album and album.get("id"):
                    albums.setdefault(album["id"], spotify_album_card(album))
            if not page.get("next"):
                break
        except (spotipy.SpotifyException, RequestException) as error:
            status = "partial" if albums else "unavailable"
            http_status = getattr(error, "http_status", None)
            if http_status == 429:
                try:
                    retry_after = max(15, int((error.headers or {}).get("Retry-After", 15)))
                except (TypeError, ValueError):
                    retry_after = 15
            logger.warning("Spotify release search failed (status=%s)", http_status)
            break
    return {"albums": list(albums.values()), "releaseStatus": status, "_retryAfter": retry_after}


def release_artists(albums, artist_rows, *, limit=12):
    """Simplified release artists already include IDs and names; no per-artist lookup."""
    images = {row["spotify_id"]: row.get("image") for row in artist_rows}
    artists = {}
    for album in albums:
        for artist in album.get("artistRefs") or []:
            artist_id = artist["id"]
            artists.setdefault(artist_id, {
                **artist, "entityType": "artist", "image": images.get(artist_id), "fromMarketRelease": True,
            })
            if len(artists) >= limit:
                return list(artists.values())
    return list(artists.values())


def spotify_artist_card(artist):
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


def fetch_spotify_home(token, *, signed_in, market="MX", include_releases=True):
    if not token:
        return {"releaseStatus": "unavailable"} if include_releases else {}

    client = spotipy.Spotify(auth=token, requests_timeout=3, retries=0, status_retries=0)
    payload = _new_albums(client, market=None if signed_in else market) if include_releases else {}
    if not signed_in:
        return payload

    try:
        artists = client.current_user_top_artists(limit=40, time_range="short_term").get("items") or []
        payload["artists"] = [spotify_artist_card(artist) for artist in artists if artist]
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
