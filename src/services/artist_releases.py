from datetime import datetime, timedelta, timezone

from flask import current_app

from ..utils.jobs import create_queue, enqueue_job, stable_job_id
from .catalog_limits import catalog_call, catalog_client, catalog_pages
from .music_catalog import is_displayable_card, spotify_image


def _spotify_release_card(album):
    artists = album.get("artists") or []
    artist_names = [artist.get("name") for artist in artists if artist.get("name")]
    return {
        "id": album.get("id"),
        "entityId": album.get("id"),
        "entityType": "album",
        "name": album.get("name"),
        "title": album.get("name"),
        "image": spotify_image(album.get("images")),
        "cover_image": spotify_image(album.get("images")),
        "artist": ", ".join(artist_names),
        "artists": artist_names,
        "url": (album.get("external_urls") or {}).get("spotify"),
        "release_date": album.get("release_date"),
        "total_tracks": album.get("total_tracks"),
        "album_group": album.get("album_group"),
        "album_type": album.get("album_type"),
    }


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


def artist_release_page_from_spotify(repos, artist_id, access_token, release_type="albums", limit=30, offset=0, *, market=None):
    if not access_token:
        return {"releases": [], "nextOffset": None, "hasMore": False, "total": 0, "unavailable": True}
    album_type = "single" if release_type == "singles" else "album"
    try:
        sp = catalog_client(access_token, timeout=3)
        page = catalog_call(sp.artist_albums, artist_id, album_type=album_type, limit=limit, offset=offset, **({"country": market} if market else {}))
        releases = []
        seen = set()
        for album in page.get("items", []) or []:
            card = _spotify_release_card(album)
            if not card.get("id") or not is_displayable_card(card):
                continue
            dedupe_key = (
                (card.get("name") or "").strip().lower(),
                str(card.get("release_date") or "")[:4],
            )
            if dedupe_key in seen:
                continue
            seen.add(dedupe_key)
            releases.append(card)

        next_offset = offset + limit if page.get("next") else None
        return {
            "releases": releases,
            "nextOffset": next_offset,
            "hasMore": bool(page.get("next")),
            "total": page.get("total") or offset + len(releases),
        }
    except Exception:
        current_app.logger.debug("Artist release page failed for %s", artist_id, exc_info=True)
        return {"releases": [], "nextOffset": None, "hasMore": False, "total": 0, "unavailable": True}


def _artist_release_preview_from_spotify(repos, artist_id, access_token, per_type=8, *, market=None):
    albums_page = artist_release_page_from_spotify(repos, artist_id, access_token, "albums", limit=per_type, offset=0, market=market)
    singles_page = artist_release_page_from_spotify(repos, artist_id, access_token, "singles", limit=per_type, offset=0, market=market)
    return {
        "unavailable": bool(albums_page.get("unavailable") or singles_page.get("unavailable")),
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


def recent_cached_artist_releases(repos, artist_ids):
    if not artist_ids or not getattr(repos, "artist_releases", None):
        return []
    since = datetime.now(timezone.utc).date() - timedelta(days=31)
    try:
        rows = repos.artist_releases.recent_for_artists(artist_ids, since)
    except Exception:
        current_app.logger.warning("Home could not load cached artist releases", exc_info=True)
        return []
    return [
        {**_artist_release_row_card(row), "artist_ids": [row["artist_id"]], "type": (row.get("metadata") or {}).get("albumType")}
        for row in rows
    ]


def artist_release_page_from_db(repos, artist_id, release_type="albums", limit=30, offset=0):
    if not getattr(repos, "artist_releases", None):
        return {"releases": [], "nextOffset": None, "hasMore": False, "total": 0, "source": "read_model"}
    rows = repos.artist_releases.list_for_artist(artist_id, release_type=release_type, limit=limit + 1, offset=offset)
    cards = [card for card in (_artist_release_row_card(row) for row in rows) if is_displayable_card(card)]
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


def artist_release_preview(repos, artist_id, access_token, per_type=8, *, market=None):
    albums_page = artist_release_page_from_db(repos, artist_id, "albums", limit=per_type, offset=0)
    singles_page = artist_release_page_from_db(repos, artist_id, "singles", limit=per_type, offset=0)
    if albums_page["releases"] or singles_page["releases"]:
        enqueue_artist_release_refresh(repos, artist_id)
        return {
            "albums": albums_page["releases"],
            "singles": singles_page["releases"],
            "albumCount": albums_page["total"],
            "singleCount": singles_page["total"],
            "source": "read_model",
        }

    preview = _artist_release_preview_from_spotify(repos, artist_id, access_token, per_type=per_type, market=market)
    preview["source"] = "spotify_live"
    return preview


def enqueue_artist_release_refresh(repos, artist_id):
    if not current_app.config.get("SPOTIFY_PERSONAL_FEATURES", True):
        return None
    if getattr(repos, "artist_releases", None) and not repos.artist_releases.should_refresh(artist_id):
        return None
    queue = create_queue(current_app.config.get("REDIS_URL"), name="spotify")
    if not queue:
        return None
    try:
        job_id = stable_job_id("artist-releases", artist_id)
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


def artist_releases_from_spotify(repos, artist_id, access_token, max_items=100):
    if not access_token:
        return [], []
    try:
        sp = catalog_client(access_token, timeout=3)
        first_page = catalog_call(sp.artist_albums, artist_id, album_type="album,single", limit=50)
        releases = []
        seen = set()
        for page in catalog_pages(sp, first_page, max_pages=8):
            for album in page.get("items", []) or []:
                card = _spotify_release_card(album)
                if not card.get("id") or not is_displayable_card(card):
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

        if current_app.config.get("SPOTIFY_PERSONAL_FEATURES", True):
            _upsert_release_cards(repos, artist_id, releases, limit=60)

        albums = [release for release in releases if release.get("album_group") == "album"]
        singles = [release for release in releases if release.get("album_group") in ("single", "appears_on", "compilation")]
        return albums, singles
    except Exception:
        current_app.logger.debug("Artist releases enrichment failed for %s", artist_id, exc_info=True)
        return [], []
