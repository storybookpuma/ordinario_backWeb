from flask import Blueprint, jsonify, current_app, request
from flask_jwt_extended import jwt_required, get_jwt_identity
from copy import deepcopy
from collections import Counter
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import os
import spotipy
from spotipy.oauth2 import SpotifyClientCredentials

from ..spotify_integration import get_valid_spotify_token
from ..services.entitlements import is_plus_user
from ..utils.api import get_int_arg, rate_limit, json_error, internal_error
from ..utils.jobs import create_queue, enqueue_job
from ..utils.perf import now_ms, elapsed_ms, log_perf

bp = Blueprint("mobile", __name__)
MOBILE_CACHE_VERSION = "v9"


def _repos():
    return current_app.extensions["repositories"]


def _cache():
    return current_app.extensions.get("cache")


def _spotify_app_token():
    client_id = os.getenv("SPOTIFY_CLIENT_ID")
    client_secret = os.getenv("SPOTIFY_CLIENT_SECRET")
    if not client_id or not client_secret:
        return None
    try:
        manager = SpotifyClientCredentials(client_id=client_id, client_secret=client_secret)
        return manager.get_access_token(as_dict=False)
    except Exception:
        current_app.logger.exception("Could not get Spotify app token")
        return None


def _session_user(repos):
    identity = get_jwt_identity()
    cache = _cache()
    cache_key = f"session_user:{identity}"
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        return cached
    finder = getattr(repos.users, "find_session_by_identity", None) or getattr(repos.users, "find_session_by_email", repos.users.find_by_email)
    user = finder(identity)
    if user and cache:
        cache.set(cache_key, user, ttl=60)
    return user


def _basic_user(repos):
    identity = get_jwt_identity()
    cache = _cache()
    cache_key = f"basic_user:{identity}"
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        return cached
    finder = getattr(repos.users, "find_basic_by_identity", None) or getattr(repos.users, "find_basic_by_email", repos.users.find_by_email)
    user = finder(identity)
    if user and cache:
        cache.set(cache_key, user, ttl=60)
    return user


def _entity_state(repos, user, entity_type, entity_id):
    if not user:
        return {"userRating": 0, "isFavorite": False}
    user_id = user.get("_id") or user.get("id")
    cache = _cache()
    cache_key = f"entity_state:{user_id}:{entity_type}:{entity_id}"
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        return cached
    rating = repos.ratings.find_user_rating(entity_type, entity_id, user_id)
    state = {
        "userRating": rating.get("rating", 0) if rating else 0,
        "isFavorite": repos.favorites.exists(user, entity_id),
    }
    if cache:
        cache.set(cache_key, state, ttl=90)
    return state


def _rating_summary(repos, entity_type, entity_id):
    return repos.ratings.summarize_entity(entity_type, entity_id)


def _comment_count(repos, entity_type, entity_id):
    try:
        return repos.comments.count_for_entity(entity_type, entity_id)
    except Exception:
        return 0


def _is_plus(user):
    return is_plus_user(user)


def _parse_datetime(value):
    if isinstance(value, datetime):
        return value
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _spotify_sync_state(user):
    last_sync = _parse_datetime(user.get("last_spotify_sync_at"))
    next_sync = last_sync + timedelta(hours=24) if last_sync else None
    can_sync_now = not next_sync or datetime.now(timezone.utc) >= next_sync
    return {
        "lastSpotifySyncAt": user.get("last_spotify_sync_at"),
        "nextSpotifySyncAt": next_sync.isoformat() if next_sync else None,
        "canSyncNow": can_sync_now,
    }


def _entity_card(row):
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
    return base


def _looks_like_raw_id(value):
    if not value or not isinstance(value, str):
        return True
    trimmed = value.strip()
    return len(trimmed) >= 18 and trimmed.replace("-", "").replace("_", "").isalnum()


def _is_incomplete_entity(row, entity_type, entity_id):
    if not row:
        return True
    name = row.get("name")
    if not name or name == entity_id or _looks_like_raw_id(name):
        return True
    if not row.get("image"):
        return True
    if entity_type in ("song", "album") and not row.get("artist"):
        return True
    return False


def _spotify_image(images):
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


def _spotify_release_card(album):
    artists = album.get("artists") or []
    artist_names = [artist.get("name") for artist in artists if artist.get("name")]
    return {
        "id": album.get("id"),
        "entityId": album.get("id"),
        "entityType": "album",
        "name": album.get("name"),
        "title": album.get("name"),
        "image": _spotify_image(album.get("images")),
        "cover_image": _spotify_image(album.get("images")),
        "artist": ", ".join(artist_names),
        "artists": artist_names,
        "url": (album.get("external_urls") or {}).get("spotify"),
        "release_date": album.get("release_date"),
        "total_tracks": album.get("total_tracks"),
        "album_group": album.get("album_group"),
        "album_type": album.get("album_type"),
    }


def _upsert_resolved_entity(repos, entity_type, entity_id, name, image=None, artist=None, album=None, spotify_url=None, metadata=None):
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


def _resolve_music_entity(repos, entity_type, entity_id, access_token=None, existing=None, timeout=3):
    """Return a complete music entity row when possible, persisting Spotify metadata.
    This is intentionally lazy: only incomplete rows trigger Spotify lookups.
    """
    row = existing if existing is not None else repos.music_entities.find(entity_type, entity_id)
    if not _is_incomplete_entity(row, entity_type, entity_id):
        return row
    if not access_token:
        return row

    try:
        sp = spotipy.Spotify(auth=access_token, requests_timeout=timeout)
        metadata = (row or {}).get("metadata") or {}

        if entity_type == "song":
            track = sp.track(entity_id)
            album = track.get("album") or {}
            artists = track.get("artists") or []
            artist_names = [artist.get("name") for artist in artists if artist.get("name")]
            metadata.update({
                "spotifyId": entity_id,
                "duration_ms": track.get("duration_ms"),
                "durationMs": track.get("duration_ms"),
                "popularity": track.get("popularity"),
                "preview_url": track.get("preview_url"),
                "artist_ids": [artist.get("id") for artist in artists if artist.get("id")],
                "album_id": album.get("id"),
                "release_date": album.get("release_date"),
            })
            return _upsert_resolved_entity(
                repos,
                entity_type,
                entity_id,
                track.get("name"),
                image=_spotify_image(album.get("images")),
                artist=", ".join(artist_names),
                album=album.get("name"),
                spotify_url=(track.get("external_urls") or {}).get("spotify"),
                metadata=metadata,
            )
        elif entity_type == "album":
            album = sp.album(entity_id)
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
            return _upsert_resolved_entity(
                repos,
                entity_type,
                entity_id,
                album.get("name"),
                image=_spotify_image(album.get("images")),
                artist=", ".join(artist_names),
                spotify_url=(album.get("external_urls") or {}).get("spotify"),
                metadata=metadata,
            )
        elif entity_type == "artist":
            artist = sp.artist(entity_id)
            metadata.update({
                "spotifyId": entity_id,
                "popularity": artist.get("popularity"),
                "followers": (artist.get("followers") or {}).get("total"),
                "genres": artist.get("genres", []),
            })
            return _upsert_resolved_entity(
                repos,
                entity_type,
                entity_id,
                artist.get("name"),
                image=_spotify_image(artist.get("images")),
                spotify_url=(artist.get("external_urls") or {}).get("spotify"),
                metadata=metadata,
            )
    except Exception:
        current_app.logger.debug("Entity resolution failed for %s:%s", entity_type, entity_id, exc_info=True)
    return row


def _ensure_album_tracks(repos, row, entity_id, access_token, timeout=6):
    metadata = (row or {}).get("metadata") or {}
    total_tracks = metadata.get("total_tracks") or metadata.get("totalTracks") or 0
    tracks = metadata.get("tracks") or []
    if tracks and (not total_tracks or len(tracks) >= int(total_tracks)):
        return row
    if not access_token:
        return row
    try:
        sp = spotipy.Spotify(auth=access_token, requests_timeout=timeout)
        album = sp.album(entity_id)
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
        return _upsert_resolved_entity(
            repos,
            "album",
            entity_id,
            album.get("name"),
            image=_spotify_image(album.get("images")),
            artist=", ".join(artist_names),
            spotify_url=(album.get("external_urls") or {}).get("spotify"),
            metadata=metadata,
        )
    except Exception:
        current_app.logger.debug("Album track enrichment failed for %s", entity_id, exc_info=True)
        return row


def _upsert_release_cards(repos, artist_id, releases, limit=20):
    cards = releases[:limit]
    for card in cards:
        existing = repos.music_entities.find("album", card.get("id"))
        metadata = (existing or {}).get("metadata") or {}
        metadata.update({
            "spotifyId": card.get("id"),
            "release_date": card.get("release_date"),
            "total_tracks": card.get("total_tracks"),
            "album_group": card.get("album_group"),
            "albumType": card.get("album_type"),
            "artist_ids": [artist_id],
        })
        repos.music_entities.upsert(
            "album",
            card.get("id"),
            card.get("name"),
            image=card.get("image"),
            artist=card.get("artist"),
            spotify_url=card.get("url"),
            metadata=metadata,
        )
    if getattr(repos, "artist_releases", None):
        repos.artist_releases.upsert_many(artist_id, cards)


def _artist_release_page_from_spotify(repos, artist_id, access_token, release_type="albums", limit=30, offset=0):
    if not access_token:
        return {"releases": [], "nextOffset": None, "hasMore": False, "total": 0}
    album_type = "single" if release_type == "singles" else "album"
    try:
        sp = spotipy.Spotify(auth=access_token, requests_timeout=6)
        page = sp.artist_albums(artist_id, album_type=album_type, limit=limit, offset=offset)
        releases = []
        seen = set()
        for album in page.get("items", []) or []:
            card = _spotify_release_card(album)
            if not card.get("id") or not _is_displayable_card(card):
                continue
            dedupe_key = (
                (card.get("name") or "").strip().lower(),
                str(card.get("release_date") or "")[:4],
            )
            if dedupe_key in seen:
                continue
            seen.add(dedupe_key)
            releases.append(card)

        try:
            _upsert_release_cards(repos, artist_id, releases, limit=min(len(releases), 12))
        except Exception:
            current_app.logger.debug("Artist release page persist failed for %s", artist_id, exc_info=True)
        next_offset = offset + limit if page.get("next") else None
        return {
            "releases": releases,
            "nextOffset": next_offset,
            "hasMore": bool(page.get("next")),
            "total": page.get("total") or offset + len(releases),
        }
    except Exception:
        current_app.logger.debug("Artist release page failed for %s", artist_id, exc_info=True)
        return {"releases": [], "nextOffset": None, "hasMore": False, "total": 0}


def _artist_release_preview_from_spotify(repos, artist_id, access_token, per_type=8):
    albums_page = _artist_release_page_from_spotify(repos, artist_id, access_token, "albums", limit=per_type, offset=0)
    singles_page = _artist_release_page_from_spotify(repos, artist_id, access_token, "singles", limit=per_type, offset=0)
    return {
        "albums": albums_page["releases"][:per_type],
        "singles": singles_page["releases"][:per_type],
        "albumCount": albums_page.get("total", len(albums_page["releases"])),
        "singleCount": singles_page.get("total", len(singles_page["releases"])),
    }


def _artist_release_row_card(row):
    return {
        "id": row.get("album_id"),
        "entityId": row.get("album_id"),
        "entityType": "album",
        "name": row.get("name"),
        "title": row.get("name"),
        "image": row.get("image"),
        "cover_image": row.get("image"),
        "artist": row.get("artist"),
        "artists": [part.strip() for part in (row.get("artist") or "").split(",") if part.strip()],
        "url": row.get("spotify_url"),
        "release_date": row.get("release_date"),
        "total_tracks": row.get("total_tracks"),
        "album_group": row.get("release_group"),
    }


def _artist_release_page_from_db(repos, artist_id, release_type="albums", limit=30, offset=0):
    if not getattr(repos, "artist_releases", None):
        return {"releases": [], "nextOffset": None, "hasMore": False, "total": 0, "source": "read_model"}
    rows = repos.artist_releases.list_for_artist(artist_id, release_type=release_type, limit=limit + 1, offset=offset)
    cards = [card for card in (_artist_release_row_card(row) for row in rows) if _is_displayable_card(card)]
    page_cards = cards[:limit]
    has_more = len(cards) > limit
    total = repos.artist_releases.count_for_artist(artist_id, release_type=release_type)
    return {
        "releases": page_cards,
        "nextOffset": offset + limit if has_more else None,
        "hasMore": has_more,
        "total": total,
        "source": "read_model",
    }


def _artist_release_preview(repos, artist_id, artist_name, access_token, per_type=8):
    albums_page = _artist_release_page_from_db(repos, artist_id, "albums", limit=per_type, offset=0)
    singles_page = _artist_release_page_from_db(repos, artist_id, "singles", limit=per_type, offset=0)
    if albums_page["releases"] or singles_page["releases"]:
        _enqueue_artist_release_refresh(artist_id)
        return {
            "albums": albums_page["releases"],
            "singles": singles_page["releases"],
            "albumCount": albums_page["total"],
            "singleCount": singles_page["total"],
            "source": "read_model",
        }

    preview = _artist_release_preview_from_spotify(repos, artist_id, access_token, per_type=per_type)
    preview["source"] = "spotify_live"
    return preview


def _enqueue_artist_release_refresh(artist_id):
    repos = _repos()
    if getattr(repos, "artist_releases", None) and not repos.artist_releases.should_refresh(artist_id):
        return None
    queue = create_queue(current_app.config.get("REDIS_URL"), name="spotify")
    if not queue:
        return None
    try:
        job_id = f"artist-releases:{artist_id}"
        return enqueue_job(
            queue,
            "src.jobs.artist_releases.refresh_artist_releases",
            artist_id,
            job_id=job_id,
            ttl=300,
            result_ttl=300,
            failure_ttl=900,
            retry_intervals=[60, 180],
        )
    except Exception:
        current_app.logger.debug("Artist release refresh enqueue failed for %s", artist_id, exc_info=True)
        return None


def _artist_releases_from_spotify(repos, artist_id, access_token, max_items=100):
    if not access_token:
        return [], []
    try:
        sp = spotipy.Spotify(auth=access_token, requests_timeout=6)
        page = sp.artist_albums(artist_id, album_type="album,single", limit=50)
        releases = []
        seen = set()
        while page and len(releases) < max_items:
            for album in page.get("items", []) or []:
                card = _spotify_release_card(album)
                if not card.get("id") or not _is_displayable_card(card):
                    continue
                dedupe_key = (
                    (card.get("name") or "").strip().lower(),
                    (card.get("album_group") or card.get("album_type") or "").strip().lower(),
                    str(card.get("release_date") or "")[:4],
                )
                if dedupe_key in seen:
                    continue
                seen.add(dedupe_key)
                releases.append(card)
                if len(releases) >= max_items:
                    break
            if not page.get("next") or len(releases) >= max_items:
                break
            page = sp.next(page)

        _upsert_release_cards(repos, artist_id, releases, limit=60)

        albums = [release for release in releases if release.get("album_group") == "album"]
        singles = [release for release in releases if release.get("album_group") in ("single", "appears_on", "compilation")]
        return albums, singles
    except Exception:
        current_app.logger.debug("Artist releases enrichment failed for %s", artist_id, exc_info=True)
        return [], []


def _is_displayable_card(card):
    name = card.get("name") or card.get("title")
    return bool(name and not _looks_like_raw_id(name))


def _has_display_image(card):
    image = (card or {}).get("image") or (card or {}).get("cover_image")
    return isinstance(image, str) and image.startswith("http")


def _visual_cards(cards):
    return [card for card in _dedupe_cards(cards) if _has_display_image(card)]


def _resolve_rows_for_home(repos, entity_type, rows, access_token=None, max_resolve=0):
    resolved = []
    remaining_resolves = max_resolve
    for row in rows:
        candidate = row
        if remaining_resolves > 0 and _is_incomplete_entity(row, entity_type, row.get("spotify_id")):
            candidate = _resolve_music_entity(
                repos,
                entity_type,
                row.get("spotify_id"),
                access_token=access_token,
                existing=row,
                timeout=2,
            )
            remaining_resolves -= 1
        card = _entity_card(candidate) if candidate else None
        if card and _is_displayable_card(card):
            resolved.append(card)
    return resolved


def _home_seed(user_id):
    bucket = int(datetime.now(timezone.utc).timestamp() // (6 * 60 * 60))
    digest = hashlib.sha256(f"{user_id}:{bucket}".encode("utf-8")).hexdigest()
    return int(digest[:12], 16)


def _card_key(card):
    if not card:
        return None
    entity_type = card.get("entityType") or card.get("entity_type") or "unknown"
    entity_id = card.get("entityId") or card.get("id") or card.get("spotifyId")
    if entity_id:
        return f"{entity_type}:{entity_id}"
    return None


def _dedupe_cards(cards):
    deduped = []
    seen = set()
    for card in cards or []:
        if not card or not _is_displayable_card(card):
            continue
        key = _card_key(card)
        if not key or key in seen:
            continue
        seen.add(key)
        deduped.append(card)
    return deduped


def _rotate_cards(cards, seed):
    cards = _dedupe_cards(cards)
    if len(cards) <= 1:
        return cards
    offset = seed % len(cards)
    return cards[offset:] + cards[:offset]


def _interleave_pools(pools, limit, seed=0):
    rotated = [_rotate_cards(pool, seed + index) for index, pool in enumerate(pools or [])]
    result = []
    seen = set()
    index = 0
    while len(result) < limit and any(index < len(pool) for pool in rotated):
        for pool in rotated:
            if index >= len(pool):
                continue
            card = pool[index]
            key = _card_key(card)
            if key and key not in seen:
                seen.add(key)
                result.append(card)
                if len(result) >= limit:
                    break
        index += 1
    return result


def _profile_item_card(item, fallback_type=None):
    if not item:
        return None
    entity_type = item.get("entityType") or item.get("entity_type") or fallback_type
    entity_id = item.get("entityId") or item.get("id") or item.get("spotifyId") or item.get("spotify_id")
    name = item.get("name") or item.get("title")
    if not name or not entity_id:
        return None
    image = item.get("image") or item.get("cover_image")
    return {
        "id": entity_id,
        "entityId": entity_id,
        "spotifyId": item.get("spotifyId") or entity_id,
        "entityType": entity_type,
        "name": name,
        "title": name,
        "artist": item.get("artist"),
        "artists": item.get("artists") or ([item.get("artist")] if item.get("artist") else []),
        "album": item.get("album"),
        "image": image,
        "cover_image": image,
        "url": item.get("url"),
        "genres": item.get("genres") or [],
        "popularity": item.get("popularity", 0),
    }


def _artist_name_card(item):
    entity_id = (item or {}).get("id") or (item or {}).get("spotifyId")
    if not item or not item.get("name") or not entity_id:
        return None
    return {
        "id": entity_id,
        "entityId": entity_id,
        "entityType": "artist",
        "name": item.get("name"),
        "title": item.get("name"),
        "image": item.get("image"),
        "cover_image": item.get("image"),
        "genres": item.get("genres") or [],
        "popularity": item.get("popularity", 0),
        "score": item.get("score"),
    }


def _signal_card(signal, entity_row=None):
    entity_type = signal.get("entity_type") or signal.get("entityType")
    entity_id = signal.get("entity_id") or signal.get("entityId") or signal.get("spotify_id") or signal.get("spotifyId")
    if entity_row:
        card = _entity_card(entity_row)
        if card:
            return card
    metadata = signal.get("metadata") or {}
    name = metadata.get("name") or signal.get("name") or entity_id
    image = metadata.get("image") or metadata.get("cover_image")
    return {
        "id": entity_id,
        "entityId": entity_id,
        "spotifyId": signal.get("spotify_id") or entity_id,
        "entityType": entity_type,
        "name": name,
        "title": name,
        "artist": metadata.get("artist") or signal.get("artist"),
        "artists": [part.strip() for part in (metadata.get("artist") or signal.get("artist") or "").split(",") if part.strip()],
        "album": metadata.get("album"),
        "image": image,
        "cover_image": image,
        "url": metadata.get("url"),
    }


def _cards_from_signals(repos, signals):
    ids_by_type = {"song": [], "album": [], "artist": []}
    for signal in signals or []:
        entity_type = signal.get("entity_type") or signal.get("entityType")
        entity_id = signal.get("entity_id") or signal.get("entityId") or signal.get("spotify_id") or signal.get("spotifyId")
        if entity_type in ids_by_type and entity_id and len(ids_by_type[entity_type]) < 80:
            ids_by_type[entity_type].append(str(entity_id))

    rows_by_key = {}
    for entity_type, ids in ids_by_type.items():
        unique_ids = list(dict.fromkeys(ids))[:80]
        if not unique_ids:
            continue
        try:
            for row in repos.music_entities.find_many(entity_type, unique_ids):
                rows_by_key[f"{entity_type}:{row.get('spotify_id')}"] = row
        except Exception:
            current_app.logger.debug("Home signal entity enrichment failed for %s", entity_type, exc_info=True)

    cards = []
    for signal in signals or []:
        entity_type = signal.get("entity_type") or signal.get("entityType")
        entity_id = signal.get("entity_id") or signal.get("entityId") or signal.get("spotify_id") or signal.get("spotifyId")
        row = rows_by_key.get(f"{entity_type}:{entity_id}")
        cards.append({**_signal_card(signal, row), "source": signal.get("source"), "signalType": signal.get("signal_type") or signal.get("signalType")})
    return _dedupe_cards(cards)


def _build_personal_home_overlay(repos, user, seed):
    user_id = str(user["_id"])
    overlay = {"albums": [], "artists": [], "recentlyListened": [], "moreAlbums": [], "moreArtists": []}
    try:
        profile = repos.taste_profiles.get_for_user(user_id) or {}
    except Exception:
        current_app.logger.debug("Home taste profile overlay failed", exc_info=True)
        profile = {}

    try:
        signals = repos.music_signals.list_for_user(user_id, limit=350)
    except Exception:
        current_app.logger.debug("Home music signal overlay failed", exc_info=True)
        signals = []

    signal_cards = _cards_from_signals(repos, signals)
    songbox_cards = [card for card in signal_cards if card.get("source") == "songbox"]
    spotify_api_cards = [card for card in signal_cards if card.get("source") == "spotify_api"]
    import_cards = [card for card in signal_cards if card.get("source") == "spotify_import"]

    core_cards = [_profile_item_card(item) for item in (profile.get("core_taste_items") or [])]
    obsession_cards = [_profile_item_card(item, "song") for item in (profile.get("obsession_tracks") or [])]
    unrated_cards = [_profile_item_card(item, "song") for item in ((profile.get("skip_listen_contrast") or {}).get("unratedObsessions") or [])]
    current_artist_cards = [_artist_name_card(item) for item in (profile.get("current_top_artists") or [])]
    historical_artist_cards = [_artist_name_card(item) for item in (profile.get("historical_top_artists") or [])]

    core_album_cards = _visual_cards([card for card in core_cards if card and card.get("entityType") == "album"])
    album_cards = _visual_cards([card for card in signal_cards + core_cards if card and card.get("entityType") == "album"])
    current_artist_cards = _visual_cards(current_artist_cards)
    historical_artist_cards = _visual_cards(historical_artist_cards)
    artist_cards = _visual_cards([card for card in signal_cards + current_artist_cards + historical_artist_cards if card and card.get("entityType") == "artist"])
    unrated_cards = _visual_cards(unrated_cards)
    obsession_cards = _visual_cards(obsession_cards)
    recent_song_cards = _visual_cards([card for card in songbox_cards + spotify_api_cards + import_cards + obsession_cards + unrated_cards if card and card.get("entityType") == "song"])

    overlay["albums"] = _interleave_pools([album_cards, core_album_cards], 12, seed)
    overlay["artists"] = _interleave_pools([current_artist_cards, artist_cards, historical_artist_cards], 20, seed + 3)
    overlay["recentlyListened"] = _interleave_pools([recent_song_cards, unrated_cards, obsession_cards], 14, seed + 7)
    overlay["moreAlbums"] = _rotate_cards(album_cards, seed + 11)[:20]
    overlay["moreArtists"] = _interleave_pools([historical_artist_cards, current_artist_cards, artist_cards], 20, seed + 13)
    return overlay


def _blend_fresh_home_payload(spotify_payload, db_payload, personal_overlay, seed):
    payload = dict(spotify_payload)
    fresh_albums = _visual_cards(payload.get("albums") or [])
    fresh_more = _visual_cards(payload.get("moreAlbums") or [])
    payload["albums"] = _visual_cards(
        fresh_albums[:8]
        + _interleave_pools([fresh_albums[8:], personal_overlay.get("albums"), db_payload.get("albums")], 12, seed)
    )[:20]
    payload["moreAlbums"] = _visual_cards(_interleave_pools(
        [personal_overlay.get("moreAlbums"), db_payload.get("moreAlbums"), fresh_more],
        20,
        seed + 17,
    ))
    payload["artists"] = _visual_cards(_interleave_pools(
        [personal_overlay.get("artists"), payload.get("artists"), db_payload.get("artists")],
        20,
        seed + 19,
    ))
    payload["moreArtists"] = _visual_cards(_interleave_pools(
        [personal_overlay.get("moreArtists"), db_payload.get("moreArtists"), payload.get("moreArtists")],
        20,
        seed + 23,
    ))
    payload["recentlyListened"] = _visual_cards(_interleave_pools(
        [personal_overlay.get("recentlyListened"), payload.get("recentlyListened"), db_payload.get("recentlyListened")],
        12,
        seed + 29,
    ))
    payload["topRated"] = db_payload.get("topRated", [])
    payload["activity"] = db_payload.get("activity", [])
    payload["source"] = "spotify_live_personalized"
    payload["mixSeed"] = seed
    return payload


def _entity_detail(row, entity_type, entity_id):
    metadata = (row or {}).get("metadata") or {}
    artist_names = [part.strip() for part in ((row or {}).get("artist") or "").split(",") if part.strip()]
    fallback_names = {"song": "Unknown Song", "album": "Unknown Album", "artist": "Unknown Artist"}
    name = (row or {}).get("name")
    if not name or name == entity_id or _looks_like_raw_id(name):
        name = fallback_names.get(entity_type, "Unknown")
    if entity_type == "song":
        return {
            "id": entity_id,
            "name": name,
            "artists": artist_names,
            "artist_ids": metadata.get("artist_ids") or [],
            "album": (row or {}).get("album"),
            "album_id": metadata.get("album_id"),
            "cover_image": (row or {}).get("image"),
            "duration_ms": metadata.get("duration_ms") or 0,
            "popularity": metadata.get("popularity", 0),
            "preview_url": metadata.get("preview_url"),
            "url": (row or {}).get("spotify_url"),
            "release_date": metadata.get("release_date"),
            "genres": metadata.get("genres", []),
            "followers": metadata.get("followers", 0),
        }
    if entity_type == "album":
        return {
            "id": entity_id,
            "name": name,
            "artists": artist_names,
            "artist_ids": metadata.get("artist_ids") or [],
            "cover_image": (row or {}).get("image"),
            "release_date": metadata.get("release_date"),
            "total_tracks": metadata.get("total_tracks") or len(metadata.get("tracks") or []),
            "url": (row or {}).get("spotify_url"),
            "tracks": metadata.get("tracks") or [],
        }
    return {
        "id": entity_id,
        "name": name,
        "image": (row or {}).get("image"),
        "genres": metadata.get("genres", []),
        "popularity": metadata.get("popularity", 0),
        "followers": metadata.get("followers", 0),
    }


def _try_spotify_home(access_token, seed=0):
    """Attempt to build home feed from Spotify API with short timeout.
    Returns (payload, bool_spotify_success) or (None, False) on failure."""
    if not access_token:
        return None, False

    try:
        sp = spotipy.Spotify(auth=access_token, requests_timeout=8)
        payload = {
            "albums": [],
            "artists": [],
            "recentlyListened": [],
            "moreAlbums": [],
            "moreArtists": [],
            "topRated": [],
            "activity": [],
            "source": "spotify_live",
            "degraded": False,
        }

        releases = []
        # New releases
        try:
            release_offset = seed % 20
            releases = sp.new_releases(limit=50, offset=release_offset, country='US')['albums']['items']
            albums = [{
                "id": album['id'],
                "name": album['name'],
                "title": album['name'],
                "artists": [artist['name'] for artist in album['artists']],
                "artist": ", ".join([artist['name'] for artist in album['artists']]),
                "url": album['external_urls']['spotify'],
                "image": album['images'][0]['url'] if album['images'] else None,
                "cover_image": album['images'][0]['url'] if album['images'] else None,
                "type": album['album_type'],
                "release_date": album.get('release_date'),
                "total_tracks": album.get('total_tracks'),
            } for album in releases]
            payload["albums"] = albums[:20]
            payload["moreAlbums"] = albums[20:40]
        except Exception:
            current_app.logger.warning("Spotify new_releases failed in mobile_home")

        # Artists from releases
        try:
            artist_ids = []
            seen_artists = set()
            for album in releases:
                for artist in album['artists']:
                    if artist['id'] not in seen_artists:
                        seen_artists.add(artist['id'])
                        artist_ids.append(artist['id'])
            artist_rows = []
            if artist_ids:
                for artist in sp.artists(artist_ids[:50]).get('artists', []):
                    if artist:
                        artist_rows.append({
                            "id": artist['id'],
                            "name": artist['name'],
                            "image": artist['images'][0]['url'] if artist['images'] else None,
                            "url": artist['external_urls']['spotify'],
                            "popularity": artist.get('popularity', 0),
                            "genres": artist.get('genres', []),
                        })
            artist_rows.sort(key=lambda x: x.get('popularity', 0), reverse=True)
            payload["artists"] = artist_rows[:20]
            payload["moreArtists"] = artist_rows[20:40]
        except Exception:
            current_app.logger.warning("Spotify artists batch failed in mobile_home")

        # Recently played
        try:
            recently_played = sp.current_user_recently_played(limit=10)
            payload["recentlyListened"] = [{
                "id": item['track']['id'],
                "name": item['track']['name'],
                "title": item['track']['name'],
                "artist": ", ".join([artist['name'] for artist in item['track']['artists']]),
                "artists": [artist['name'] for artist in item['track']['artists']],
                "album": item['track']['album']['name'],
                "image": item['track']['album']['images'][0]['url'] if item['track']['album']['images'] else None,
                "cover_image": item['track']['album']['images'][0]['url'] if item['track']['album']['images'] else None,
                "url": item['track']['external_urls']['spotify'],
            } for item in recently_played.get('items', [])]
        except Exception:
            current_app.logger.warning("Spotify recently_played failed in mobile_home")

        return payload, True
    except Exception:
        current_app.logger.warning("Spotify home feed attempt failed entirely")
        return None, False


def _build_top_rated(repos):
    results = []
    for item in repos.ratings.top_rated("song", 10):
        entity_id = item["_id"]
        row = repos.music_entities.find("song", entity_id)
        card = _entity_card(row) if row else {}
        name = card.get("name") or item.get("name")
        if not name or _looks_like_raw_id(name):
            continue
        results.append({
            "entityId": entity_id,
            "entityType": "song",
            "averageRating": round(item["averageRating"], 2) if item["averageRating"] else 0,
            "ratingCount": item["ratingCount"],
            "name": name,
            "image": card.get("image") or item.get("image"),
            "artist": card.get("artist") or item.get("artist"),
        })
    return results


def _build_db_home(repos, user, seed=None, personal_overlay=None, access_token=None):
    """Build home feed exclusively from database (read model fallback)."""
    seed = _home_seed(user["_id"]) if seed is None else seed
    personal_overlay = personal_overlay or _build_personal_home_overlay(repos, user, seed)
    albums = _resolve_rows_for_home(repos, "album", repos.music_entities.recent_by_type("album", limit=80), access_token=access_token, max_resolve=4)
    artists = _resolve_rows_for_home(repos, "artist", repos.music_entities.recent_by_type("artist", limit=80), access_token=access_token, max_resolve=4)
    songs = _resolve_rows_for_home(repos, "song", repos.music_entities.recent_by_type("song", limit=50), access_token=access_token, max_resolve=10)
    top_rated = _build_top_rated(repos)

    following_ids = user.get("following", [])
    relevant_ids = list(set(following_ids + [str(user["_id"])]))
    activity = []
    try:
        activity_rows = repos.ratings.client.rpc("activity_feed", {
            "p_user_ids": relevant_ids,
            "p_limit": 10,
        })
        activity = [{
            "type": row.get("type"),
            "entityType": row.get("entity_type"),
            "entityId": row.get("entity_id"),
            "username": row.get("username") or "Usuario",
            "userPhoto": row.get("user_photo"),
            "text": row.get("text"),
            "rating": row.get("rating"),
            "name": row.get("name"),
            "image": row.get("image"),
            "artist": row.get("artist"),
            "timestamp": row.get("occurred_at"),
        } for row in activity_rows]
    except Exception:
        current_app.logger.warning("Activity feed RPC failed in mobile_home fallback")

    albums_with_images = _visual_cards(albums)
    artists_with_images = _visual_cards(artists)
    songs_with_images = _visual_cards(songs)
    mixed_albums = _interleave_pools([personal_overlay.get("albums"), albums_with_images], 40, seed)
    mixed_artists = _interleave_pools([personal_overlay.get("artists"), artists_with_images], 40, seed + 5)
    mixed_songs = _interleave_pools([personal_overlay.get("recentlyListened"), songs_with_images], 12, seed + 9)

    return {
        "albums": mixed_albums[:20],
        "artists": mixed_artists[:20],
        "recentlyListened": mixed_songs[:12],
        "moreAlbums": _interleave_pools([personal_overlay.get("moreAlbums"), mixed_albums[20:], albums_with_images[20:]], 20, seed + 13),
        "moreArtists": _interleave_pools([personal_overlay.get("moreArtists"), mixed_artists[20:], artists_with_images[20:]], 20, seed + 17),
        "topRated": top_rated,
        "activity": activity,
        "source": "read_model_personalized",
        "degraded": True,
        "mixSeed": seed,
    }


def _build_entity_public_payload(repos, entity_type, entity_id, access_token=None):
    row = _resolve_music_entity(repos, entity_type, entity_id, access_token=access_token)
    if entity_type == "album":
        row = _ensure_album_tracks(repos, row, entity_id, access_token)
    detail = _entity_detail(row, entity_type, entity_id)
    detail.update(_rating_summary(repos, entity_type, entity_id))
    detail["commentCount"] = _comment_count(repos, entity_type, entity_id)

    if entity_type == "artist":
        artist_name = detail.get("name")
        preview = _artist_release_preview(repos, entity_id, artist_name, access_token, per_type=8)
        albums = preview["albums"]
        singles = preview["singles"]
        album_count = preview["albumCount"]
        single_count = preview["singleCount"]
        if not albums and artist_name and not artist_name.startswith("Unknown"):
            album_rows = repos.music_entities.client.select(
                repos.music_entities.table,
                entity_type="album",
                artist_ilike=f"%{artist_name}%",
                order="updated_at.desc",
                limit=get_int_arg("albumLimit", 24, minimum=0, maximum=50),
            )
            albums = [card for card in (_entity_card(album) for album in album_rows) if _is_displayable_card(card)]
            album_count = len(albums)
        return {"artist": detail, "albums": albums, "singles": singles, "albumCount": album_count, "singleCount": single_count, "releaseSource": preview.get("source")}
    return {entity_type: detail}


def _backfill_authorized():
    secret = os.getenv("BACKFILL_SECRET")
    provided = request.headers.get("X-Backfill-Secret")
    return bool(secret and provided and hmac.compare_digest(secret, provided))


def _candidate_incomplete_rows(repos, scan_limit):
    rows = []
    for entity_type in ("song", "album", "artist"):
        for row in repos.music_entities.recent_by_type(entity_type, limit=scan_limit):
            if _is_incomplete_entity(row, entity_type, row.get("spotify_id")):
                rows.append(row)
    return rows


def _normalize_signal(signal):
    metadata = signal.get("metadata") or {}
    return {
        "source": signal.get("source"),
        "signalType": signal.get("signalType") or signal.get("signal_type"),
        "entityType": signal.get("entityType") or signal.get("entity_type"),
        "entityId": signal.get("entityId") or signal.get("entity_id"),
        "spotifyId": signal.get("spotifyId") or signal.get("spotify_id"),
        "strength": float(signal.get("strength") or 0),
        "occurredAt": str(signal.get("occurredAt") or signal.get("occurred_at") or ""),
        "metadata": metadata,
    }


def _signal_to_item(signal):
    metadata = signal.get("metadata") or {}
    return {
        "entityType": signal.get("entityType"),
        "entityId": signal.get("entityId") or signal.get("spotifyId"),
        "name": metadata.get("name") or metadata.get("album") or signal.get("entityId"),
        "image": metadata.get("image"),
        "artist": metadata.get("artist"),
        "source": signal.get("source"),
        "signalType": signal.get("signalType"),
    }


def _build_taste_wall_payload(repos, user_id, limit=50, cursor=None):
    rows = repos.music_signals.recent_for_user_cursor(user_id, limit=limit + 1, cursor=cursor)
    page_rows = rows[:limit]
    normalized = [_normalize_signal(signal) for signal in page_rows]
    type_counts = Counter(signal["entityType"] for signal in normalized if signal.get("entityType") in ("song", "album", "artist"))
    top_type = type_counts.most_common(1)[0][0] if type_counts else None
    current_era = {
        "song": "Track diary era",
        "album": "Album mode",
        "artist": "Artist deep-dive era",
    }.get(top_type, "Building a taste archive")

    seen = set()
    pinned = []
    for signal in sorted(normalized, key=lambda item: item.get("strength") or 0, reverse=True):
        key = f"{signal.get('entityType')}:{signal.get('entityId')}"
        if key in seen or signal.get("entityType") not in ("song", "album", "artist"):
            continue
        seen.add(key)
        pinned.append(_signal_to_item(signal))
        if len(pinned) == 4:
            break

    recent = []
    seen_recent = set()
    for signal in normalized:
        key = f"{signal.get('entityType')}:{signal.get('entityId')}"
        if key in seen_recent or signal.get("entityType") not in ("song", "album", "artist"):
            continue
        seen_recent.add(key)
        recent.append(_signal_to_item(signal))
        if len(recent) == 6:
            break

    next_cursor = None
    if len(rows) > limit and page_rows:
        next_cursor = str(page_rows[-1].get("occurred_at") or page_rows[-1].get("occurredAt") or "") or None

    return {
        "currentEra": current_era,
        "totalSignals": len(normalized),
        "dominantType": top_type.capitalize() + "s" if top_type else "None yet",
        "pinnedItems": pinned,
        "recentItems": recent,
        "sourceCounts": dict(Counter(signal.get("source") for signal in normalized if signal.get("source"))),
        "nextCursor": next_cursor,
        "hasMore": bool(next_cursor),
    }


def _build_mobile_profile_payload(repos, user):
    user_id = str(user["_id"])
    favorites = repos.favorites.list_for_user(user)
    following_ids = (user.get("following") or [])[:12]
    following_users = repos.users.find_many_by_ids(following_ids) if following_ids else []
    return {
        "user": {
            "id": user_id,
            "username": user.get("username"),
            "profile_picture": user.get("profile_picture"),
            "plan": user.get("plan", "free"),
            "lastSpotifySyncAt": user.get("last_spotify_sync_at"),
        },
        "favorites": favorites,
        "tasteWall": _build_taste_wall_payload(repos, user_id, limit=50),
        "followingUsers": following_users,
        "stats": {
            "favorites": len(favorites),
            "following": len(user.get("following") or []),
        },
        "sync": _spotify_sync_state(user),
    }

@bp.route("/mobile/home", methods=["GET"])
@jwt_required()
@rate_limit(120)
def mobile_home():
    started = now_ms()
    repos = _repos()
    user = _session_user(repos)
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404
    cache = _cache()
    cache_key = f"mobile:home:{MOBILE_CACHE_VERSION}:{user['_id']}"
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        log_perf("mobile_home", duration_ms=elapsed_ms(started), cache_hit=True, source=cached.get("source"))
        return jsonify(cached), 200

    identity = get_jwt_identity()
    try:
        seed = _home_seed(user["_id"])
        personal_overlay = _build_personal_home_overlay(repos, user, seed)
        access_token = get_valid_spotify_token(identity, repos.users) or _spotify_app_token()
        # Attempt hybrid: Spotify live for fresh data, DB fallback for resilience
        spotify_payload, spotify_ok = _try_spotify_home(access_token, seed=seed)

        if spotify_ok and spotify_payload:
            # Always enrich with DB data for sections Spotify can't provide
            db_payload = _build_db_home(repos, user, seed=seed, personal_overlay=personal_overlay, access_token=access_token)
            payload = _blend_fresh_home_payload(spotify_payload, db_payload, personal_overlay, seed)
            ttl = 300  # 5 min for Spotify-enriched data
        else:
            payload = _build_db_home(repos, user, seed=seed, personal_overlay=personal_overlay, access_token=access_token)
            ttl = 180  # 3 min for DB-only fallback

        if cache:
            cache.set(cache_key, payload, ttl=ttl)
        log_perf("mobile_home", duration_ms=elapsed_ms(started), cache_hit=False, source=payload.get("source"), ttl=ttl)
        return jsonify(payload), 200
    except Exception:
        current_app.logger.exception("Error building mobile home")
        return internal_error("Error al cargar Home.")


@bp.route("/mobile/profile/me", methods=["GET"])
@jwt_required()
@rate_limit(120)
def mobile_profile_me():
    started = now_ms()
    repos = _repos()
    user = _session_user(repos)
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404

    cache = _cache()
    cache_key = f"mobile:profile:{MOBILE_CACHE_VERSION}:{user['_id']}"
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        log_perf("mobile_profile", duration_ms=elapsed_ms(started), cache_hit=True)
        return jsonify(cached), 200

    try:
        payload = _build_mobile_profile_payload(repos, user)
        if cache:
            cache.set(cache_key, payload, ttl=180)
        log_perf("mobile_profile", duration_ms=elapsed_ms(started), cache_hit=False)
        return jsonify(payload), 200
    except Exception:
        current_app.logger.exception("Error loading mobile profile")
        return internal_error("Error al cargar perfil.")


@bp.route("/mobile/entity/<entity_type>/<entity_id>", methods=["GET"])
@jwt_required()
@rate_limit(180)
def mobile_entity(entity_type, entity_id):
    started = now_ms()
    if entity_type not in ("song", "album", "artist"):
        return json_error("Tipo de entidad inválido.", 400, code="invalid_entity_type")

    repos = _repos()
    user = _basic_user(repos)
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404
    user_id = user.get("_id") or user.get("id")
    cache = _cache()
    public_cache_key = f"mobile:entity_public:{MOBILE_CACHE_VERSION}:{entity_type}:{entity_id}"

    try:
        identity = get_jwt_identity()
        access_token = get_valid_spotify_token(identity, repos.users) or _spotify_app_token()
        public_payload = cache.get(public_cache_key) if cache else None
        public_cache_hit = public_payload is not None
        if public_payload is None:
            public_payload = _build_entity_public_payload(repos, entity_type, entity_id, access_token=access_token)
            if cache:
                cache.set(public_cache_key, public_payload, ttl=600)

        payload = deepcopy(public_payload)
        detail = payload.get(entity_type)
        if detail:
            detail.update(_entity_state(repos, user, entity_type, entity_id))

        log_perf("mobile_entity", duration_ms=elapsed_ms(started), public_cache_hit=public_cache_hit, entity_type=entity_type)
        return jsonify(payload), 200
    except Exception:
        current_app.logger.exception("Error loading mobile entity")
        return internal_error("Error al cargar detalle.")


@bp.route("/mobile/entity/artist/<artist_id>/releases", methods=["GET"])
@jwt_required()
@rate_limit(180)
def mobile_artist_releases(artist_id):
    started = now_ms()
    release_type = request.args.get("type", "albums")
    if release_type not in ("albums", "singles"):
        return json_error("Tipo de lanzamiento inválido.", 400, code="invalid_release_type")
    limit = get_int_arg("limit", 30, minimum=1, maximum=50)
    offset = get_int_arg("offset", 0, minimum=0, maximum=1000)

    repos = _repos()
    user = _basic_user(repos)
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404

    cache = _cache()
    cache_key = f"mobile:artist_releases:{MOBILE_CACHE_VERSION}:{artist_id}:{release_type}:{limit}:{offset}"
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        log_perf("mobile_artist_releases", duration_ms=elapsed_ms(started), cache_hit=True, release_type=release_type)
        return jsonify(cached), 200

    try:
        identity = get_jwt_identity()
        access_token = get_valid_spotify_token(identity, repos.users) or _spotify_app_token()
        payload = _artist_release_page_from_db(repos, artist_id, release_type=release_type, limit=limit, offset=offset)
        if payload["releases"]:
            _enqueue_artist_release_refresh(artist_id)
        else:
            payload = _artist_release_page_from_spotify(repos, artist_id, access_token, release_type=release_type, limit=limit, offset=offset)
            payload["source"] = "spotify_live"
        payload["type"] = release_type
        payload["limit"] = limit
        payload["offset"] = offset
        if cache:
            cache.set(cache_key, payload, ttl=1800)
        log_perf("mobile_artist_releases", duration_ms=elapsed_ms(started), cache_hit=False, release_type=release_type, source=payload.get("source"))
        return jsonify(payload), 200
    except Exception:
        current_app.logger.exception("Error loading mobile artist releases")
        return internal_error("Error al cargar lanzamientos.")


@bp.route("/mobile/premium/insights", methods=["GET"])
@jwt_required()
@rate_limit(90)
def mobile_premium_insights():
    repos = _repos()
    user = _basic_user(repos)
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404
    if not _is_plus(user):
        return jsonify({"isPlus": False, "message": "Plus requerido."}), 403

    cache = _cache()
    cache_key = f"mobile:premium:{MOBILE_CACHE_VERSION}:{user['_id']}:insights"
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        return jsonify(cached), 200

    try:
        latest_import = repos.spotify_import_batches.latest_completed_for_user(user["_id"])
        summary = (latest_import or {}).get("summary") or {}
        profile = repos.taste_profiles.get_for_user(user["_id"])
        payload = {
            "isPlus": True,
            "hasImport": bool(latest_import),
            "latestImport": latest_import,
            "summary": summary,
            "recentPlays": [],
            "songboxContrast": {
                "ratedImportedSongs": (profile or {}).get("songbox_vs_spotify_score", {}).get("overlapCount", 0),
                "ratedSongs": (profile or {}).get("rating_bias", {}).get("ratingCount", 0),
                "importedSongsSample": summary.get("uniqueTracks") or summary.get("processedPlays") or 0,
            },
            "tasteProfile": profile,
            "sync": _spotify_sync_state(user),
            "source": "read_model",
        }
        if cache:
            cache.set(cache_key, payload, ttl=300)
        return jsonify(payload), 200
    except Exception:
        current_app.logger.exception("Error loading mobile premium insights")
        return internal_error("Error al cargar insights.")


@bp.route("/mobile/admin/backfill-entities", methods=["POST"])
@rate_limit(10)
def mobile_backfill_entities():
    if not _backfill_authorized():
        return jsonify({"message": "No autorizado."}), 403

    repos = _repos()
    cache = _cache()
    body = request.get_json(silent=True) or {}
    limit = max(1, min(int(body.get("limit") or 25), 75))
    scan_limit = max(limit, min(int(body.get("scanLimit") or 250), 750))
    access_token = _spotify_app_token()
    if not access_token:
        return jsonify({"message": "Spotify app credentials unavailable."}), 503

    attempted = 0
    resolved = 0
    failed = 0
    resolved_entities = []
    try:
        for row in _candidate_incomplete_rows(repos, scan_limit):
            if attempted >= limit:
                break
            entity_type = row.get("entity_type")
            entity_id = row.get("spotify_id")
            if not entity_type or not entity_id:
                continue
            attempted += 1
            before_incomplete = _is_incomplete_entity(row, entity_type, entity_id)
            updated = _resolve_music_entity(
                repos,
                entity_type,
                entity_id,
                access_token=access_token,
                existing=row,
                timeout=4,
            )
            after_incomplete = _is_incomplete_entity(updated, entity_type, entity_id)
            if before_incomplete and not after_incomplete:
                resolved += 1
                resolved_entities.append({"entityType": entity_type, "entityId": entity_id})
                if cache:
                    cache.delete(f"mobile:entity_public:{MOBILE_CACHE_VERSION}:{entity_type}:{entity_id}")
            else:
                failed += 1

        if cache and resolved:
            cache.delete_prefix("mobile:home:v")
        return jsonify({
            "attempted": attempted,
            "resolved": resolved,
            "failed": failed,
            "resolvedEntities": resolved_entities[:20],
        }), 200
    except Exception:
        current_app.logger.exception("Error backfilling music entities")
        return internal_error("Error al completar metadata.")


@bp.route("/mobile/admin/refresh-artist-releases", methods=["POST"])
@rate_limit(10)
def mobile_refresh_artist_releases():
    if not _backfill_authorized():
        return jsonify({"message": "No autorizado."}), 403

    body = request.get_json(silent=True) or {}
    artist_id = str(body.get("artistId") or body.get("artist_id") or "").strip()
    force = bool(body.get("force"))
    if not artist_id:
        return json_error("artistId es requerido.", 400, code="missing_artist_id")

    queue = create_queue(current_app.config.get("REDIS_URL"), name="spotify")
    if queue:
        try:
            job = enqueue_job(
                queue,
                "src.jobs.artist_releases.refresh_artist_releases",
                artist_id,
                kwargs={"force": force},
                job_id=f"artist-releases:{artist_id}",
                ttl=300,
                result_ttl=300,
                failure_ttl=900,
                retry_intervals=[60, 180],
            )
            return jsonify({"queued": True, "jobId": job.id, "artistId": artist_id}), 202
        except Exception:
            current_app.logger.debug("Manual artist release enqueue failed for %s", artist_id, exc_info=True)

    from ..jobs.artist_releases import refresh_artist_releases
    result = refresh_artist_releases(artist_id, force=force)
    return jsonify({"queued": False, **result}), 200


@bp.route("/mobile/admin/prewarm", methods=["POST"])
@rate_limit(10)
def mobile_prewarm():
    if not _backfill_authorized():
        return jsonify({"message": "No autorizado."}), 403

    repos = _repos()
    cache = _cache()
    body = request.get_json(silent=True) or {}
    limit = max(1, min(int(body.get("limit") or 10), 50))
    users = repos.users.recent_active_sessions(limit=limit)
    warmed = 0
    failed = 0

    for user in users:
        try:
            cache_key = f"mobile:home:{MOBILE_CACHE_VERSION}:{user['_id']}"
            if cache and cache.get(cache_key) is not None:
                warmed += 1
                continue
            access_token = get_valid_spotify_token(user.get("email"), repos.users)
            spotify_payload, spotify_ok = _try_spotify_home(access_token)
            if spotify_ok and spotify_payload:
                db_payload = _build_db_home(repos, user)
                spotify_payload["topRated"] = db_payload["topRated"]
                spotify_payload["activity"] = db_payload["activity"]
                if not spotify_payload.get("albums"):
                    spotify_payload["albums"] = db_payload["albums"]
                    spotify_payload["moreAlbums"] = db_payload["moreAlbums"]
                if not spotify_payload.get("artists"):
                    spotify_payload["artists"] = db_payload["artists"]
                    spotify_payload["moreArtists"] = db_payload["moreArtists"]
                if not spotify_payload.get("recentlyListened"):
                    spotify_payload["recentlyListened"] = db_payload["recentlyListened"]
                payload = spotify_payload
                ttl = 300
            else:
                payload = _build_db_home(repos, user)
                ttl = 180
            if cache:
                cache.set(cache_key, payload, ttl=ttl)
            warmed += 1
        except Exception:
            failed += 1
            current_app.logger.exception("Failed to prewarm user home")

    return jsonify({"attempted": len(users), "warmed": warmed, "failed": failed}), 200
