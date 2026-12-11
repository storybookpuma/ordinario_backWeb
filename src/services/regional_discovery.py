"""Precompute SongBox's editorial selection with Spotify's public catalog."""

import logging
import unicodedata
from datetime import date, datetime, timezone

import click
import spotipy
from flask.cli import with_appcontext
from redis.exceptions import RedisError
from requests import RequestException

from ..utils.session import get_cache
from .music_catalog import get_spotify_app_token
from .spotify_home import spotify_album_card, spotify_artist_card

logger = logging.getLogger(__name__)

# SongBox's editorial input. Artist selection is unrelated to listening data.
EDITORIAL_ARTISTS = {
    "MX": (
        "Natalia Lafourcade", "Silvana Estrada", "Humbe", "Carín León",
        "Grupo Frontera", "Fuerza Regida", "Danna", "Bellakath",
    ),
    "ES": (
        "ROSALÍA", "Aitana", "Amaia", "Judeline",
        "Alizzz", "Bad Gyal", "Quevedo", "C. Tangana",
    ),
}
SPOTIFY_HOME_BACKOFF_KEY = "mobile:home:spotify-app:rate-limit"
SNAPSHOT_TTL = 900
RELEASE_WINDOW_DAYS = 42


def _snapshot_key(market):
    return f"mobile:home:regional-discovery:v1:{market}"


def _matching_name(name):
    return unicodedata.normalize("NFKC", name).strip().casefold()


def _recent_releases(albums, today):
    recent = []
    for card in albums:
        try:
            age = (today - date.fromisoformat(card.get("release_date") or "")).days
        except ValueError:
            continue
        if 0 <= age <= RELEASE_WINDOW_DAYS:
            recent.append(card)
    return recent


def build_regional_discovery(client, market, selected_names, *, today=None):
    """Use one artist lookup and one releases page per editorial entry, off the request path."""
    artists = {}
    releases = {}
    if today is None:
        today = datetime.now(timezone.utc).date()

    for name in selected_names:
        result = client.search(q=name, type="artist", market=market, limit=5)
        matches = {
            row["id"]: row for row in (result.get("artists") or {}).get("items") or []
            if row and row.get("id") and _matching_name(row.get("name") or "") == _matching_name(name)
        }
        if len(matches) != 1:
            # Do not present an unrelated artist when a name is ambiguous.
            continue
        artist = next(iter(matches.values()))
        artist_id = artist["id"]
        if artist_id in artists:
            continue
        artists[artist_id] = {**spotify_artist_card(artist), "fromMarketRelease": True}

        page = client.artist_albums(artist_id, include_groups="album,single", country=market, limit=10)
        for album in (page.get("items") or []):
            if not album or not album.get("id"):
                continue
            card = spotify_album_card(album)
            if card["name"] and card["image"] and artist_id in card["artist_ids"]:
                releases.setdefault(card["id"], card)

    ordered = sorted(releases.values(), key=lambda card: card.get("release_date") or "", reverse=True)
    seen_titles = set()
    distinct = []
    for card in ordered:
        key = (_matching_name(card["name"]), tuple(sorted(card["artist_ids"])))
        if key not in seen_titles:
            distinct.append(card)
            seen_titles.add(key)

    def prioritize_artists(cards, limit):
        primary_artists = set()
        first = []
        rest = []
        for card in cards:
            lead = card["artist_ids"][0]
            if lead in primary_artists:
                rest.append(card)
            else:
                primary_artists.add(lead)
                first.append(card)
        return (first + rest)[:limit]

    return {
        "artists": list(artists.values()),
        "recent": prioritize_artists(_recent_releases(distinct, today), 12),
        "albums": prioritize_artists(
            [card for card in distinct if (card.get("release_date") or "") <= today.isoformat()], 20,
        ),
    }


def read_regional_discovery(cache, market):
    if not cache or market not in EDITORIAL_ARTISTS:
        return None
    try:
        return cache.get(_snapshot_key(market))
    except RedisError:
        logger.debug("Could not read regional discovery snapshot", exc_info=True)
        return None


def refresh_regional_discovery(cache, market):
    """Publish a complete, expiring snapshot, with no persisted Spotify data."""
    acquire = getattr(cache, "acquire_build_lock", None)
    if acquire is None:
        return {"status": "redis_required"}
    key = _snapshot_key(market)
    release = acquire(key, wait_seconds=0, lease_seconds=90)
    if release is None:
        return {"status": "busy"}

    try:
        if cache.get(SPOTIFY_HOME_BACKOFF_KEY):
            return {"status": "rate_limited"}
        token = get_spotify_app_token()
        if not token:
            return {"status": "missing_catalog_token"}
        client = spotipy.Spotify(auth=token, requests_timeout=3, retries=0, status_retries=0)
        try:
            snapshot = build_regional_discovery(client, market, EDITORIAL_ARTISTS[market])
        except (spotipy.SpotifyException, RequestException) as error:
            if getattr(error, "http_status", None) == 429:
                try:
                    retry_after = max(15, int((error.headers or {}).get("Retry-After", 15)))
                except (TypeError, ValueError):
                    retry_after = 15
                cache.set(SPOTIFY_HOME_BACKOFF_KEY, True, ttl=retry_after)
                return {"status": "rate_limited"}
            logger.warning("Regional discovery refresh could not load catalog (market=%s, status=%s)",
                           market, getattr(error, "http_status", None))
            return {"status": "unavailable"}
        if not snapshot["artists"]:
            return {"status": "no_matches"}
        cache.set(key, snapshot, ttl=SNAPSHOT_TTL)
        return {"status": "updated", **{field: len(values) for field, values in snapshot.items()}}
    finally:
        release()


@click.command("refresh-regional-discovery")
@click.option("--market", type=click.Choice(tuple(EDITORIAL_ARTISTS)), required=True)
@with_appcontext
def refresh_regional_discovery_command(market):
    """Update the temporary editorial catalog for one country."""
    result = refresh_regional_discovery(get_cache(), market)
    click.echo(f"{market}: " + ", ".join(f"{key}={value}" for key, value in result.items()))
    if result["status"] not in {"updated", "busy", "rate_limited"}:
        raise click.ClickException("No se pudo actualizar la selección regional.")
