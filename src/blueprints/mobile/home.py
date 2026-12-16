import hashlib
import time
from collections import Counter
from copy import deepcopy
from datetime import date, datetime, timezone
from math import ceil

from flask import current_app, has_app_context, jsonify
from flask_jwt_extended import get_jwt_identity, jwt_required
from redis.exceptions import RedisError

from ...services.artist_releases import recent_cached_artist_releases
from ...services.home_edition import home_edition
from ...services.home_public_data import get_home_public_inputs
from ...services.music_catalog import (
    entity_card,
    get_spotify_app_token,
    is_displayable_card,
    is_incomplete_entity,
    resolve_music_entity,
)
from ...services.regional_discovery import (
    EDITORIAL_ARTISTS,
    SPOTIFY_HOME_BACKOFF_KEY,
    read_regional_discovery,
)
from ...services.spotify_home import fetch_spotify_home, release_artists
from ...spotify_integration import get_valid_spotify_token, spotify_personal_features_enabled
from ...utils.api import internal_error, rate_limit
from ...utils.cache import mobile_home_cache_key
from ...utils.catalog_market import get_catalog_market
from ...utils.perf import elapsed_ms, log_perf, now_ms
from ...utils.session import get_cache, get_repositories, get_session_user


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
        if remaining_resolves > 0 and is_incomplete_entity(row, entity_type, row.get("spotify_id")):
            candidate = resolve_music_entity(
                repos,
                entity_type,
                row.get("spotify_id"),
                access_token=access_token,
                existing=deepcopy(row),
                timeout=2,
            )
            remaining_resolves -= 1
        card = entity_card(candidate) if candidate else None
        if card and is_displayable_card(card):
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
        if not card or not is_displayable_card(card):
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
        card = entity_card(entity_row)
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
        card = _signal_card(signal, row)
        source = signal.get("source")
        signal_type = signal.get("signal_type") or signal.get("signalType")
        metadata = signal.get("metadata") or {}
        if entity_type == "song":
            if source == "spotify_api" and signal_type == "recent_play":
                card = {**card, "playedAt": metadata.get("playedAt")}
            elif source == "spotify_import" and signal_type == "imported_play":
                duration = metadata.get("msPlayed") or 0
                if not metadata.get("skipped") and isinstance(duration, (int, float)) and duration > 0:
                    card = {**card, "playedAt": signal.get("occurred_at")}
        cards.append(card)
    return cards


def _build_personal_home_overlay(repos, user, seed):
    user_id = str(user["_id"])
    overlay = {"albums": [], "artists": [], "recentlyListened": [], "moreAlbums": [], "moreArtists": []}
    personal_enabled = not has_app_context() or spotify_personal_features_enabled()
    profile = {}
    if personal_enabled:
        try:
            profile = repos.taste_profiles.get_for_user(user_id) or {}
        except Exception:
            current_app.logger.debug("Home taste profile overlay failed", exc_info=True)

    try:
        filters = {} if personal_enabled else {"source": "songbox"}
        signals = repos.music_signals.list_for_user(user_id, limit=350, **filters)
    except Exception:
        current_app.logger.debug("Home music signal overlay failed", exc_info=True)
        signals = []

    if not personal_enabled:
        # The public overlay only uses albums and artists. SongBox ratings
        # and favorites are never plays. Keep the same 350-event window.
        signals = [
            signal for signal in signals
            if (signal.get("entity_type") or signal.get("entityType")) in ("artist", "album")
        ]
    signal_cards = _cards_from_signals(repos, signals)
    core_cards = [_profile_item_card(item) for item in (profile.get("core_taste_items") or [])]
    unrated_cards = [_profile_item_card(item, "song") for item in ((profile.get("skip_listen_contrast") or {}).get("unratedObsessions") or [])]
    current_artists = profile.get("current_top_artists") or []
    current_artist_cards = [_artist_name_card(item) for item in current_artists]
    historical_artist_cards = [_artist_name_card(item) for item in (profile.get("historical_top_artists") or [])]

    core_album_cards = _visual_cards([card for card in core_cards if card and card.get("entityType") == "album"])
    album_cards = _visual_cards([card for card in signal_cards + core_cards if card and card.get("entityType") == "album"])
    current_artist_cards = _visual_cards(current_artist_cards)
    historical_artist_cards = _visual_cards(historical_artist_cards)
    artist_cards = _visual_cards([card for card in signal_cards + current_artist_cards + historical_artist_cards if card and card.get("entityType") == "artist"])
    played = [card for card in signal_cards if card.get("playedAt")]

    overlay["albums"] = _interleave_pools([album_cards, core_album_cards], 12, seed)
    overlay["artists"] = _interleave_pools([current_artist_cards, artist_cards, historical_artist_cards], 20, seed + 3)
    overlay["recentlyListened"] = _dedupe_cards(played)[:12]
    overlay["moreAlbums"] = _rotate_cards(album_cards, seed + 11)[:20]
    overlay["moreArtists"] = _interleave_pools([historical_artist_cards, current_artist_cards, artist_cards], 20, seed + 13)
    overlay["listeningArtists"] = current_artists
    overlay["ratingCandidates"] = unrated_cards
    overlay["ratingPlays"] = played[:25]
    return overlay


def _additional_cards(primary, candidates):
    excluded = {_card_key(card) for card in primary}
    return [card for card in _visual_cards(candidates) if _card_key(card) not in excluded][:20]


def _ordered_releases(cards, listening_artists, *, today=None):
    today = today or datetime.now(timezone.utc).date()
    artist_ids = {artist["id"] for artist in listening_artists if artist.get("id")}
    names = {artist["name"].strip().casefold() for artist in listening_artists if artist.get("name")}
    releases = []
    for card in _visual_cards(cards):
        timestamp = card.get("release_date") or ""
        try:
            age = (today - date.fromisoformat(timestamp)).days
        except (TypeError, ValueError):
            age = None
        matches_artist = artist_ids.intersection(card.get("artist_ids") or []) or any(
            name.strip().casefold() in names for name in (card.get("artists") or [])
        )
        if age is not None and 0 <= age <= 31 and matches_artist:
            card = {**card, "fromListeningArtist": True}
        releases.append(card)
    return sorted(releases, key=lambda card: (bool(card.get("fromListeningArtist")), card.get("release_date") or ""), reverse=True)


def _rating_suggestions(repos, user_id, recent_events, profile_candidates, saved_plays):
    # Spotify's live response can contain repeated tracks. Count unique play events.
    counts = Counter(track_id for track_id, _ in {
        (card["id"], card["playedAt"]) for card in recent_events if card.get("id") and card.get("playedAt")
    })
    repeated = [card for card in recent_events if counts[card.get("id")] > 1]
    plays_by_id = {card["id"]: card for card in _dedupe_cards([*recent_events, *saved_plays])}
    candidates = _dedupe_cards([
        *repeated,
        *(plays_by_id.get(card["id"], card) for card in profile_candidates if card),
    ])
    if not candidates:
        return []
    try:
        rated = repos.ratings.rated_entity_ids("song", [card["id"] for card in candidates], user_id)
    except Exception:
        current_app.logger.warning("Home could not verify pending ratings", exc_info=True)
        return []
    return [card for card in candidates if card["id"] not in rated][:3]


def _blend_fresh_home_payload(live, fallback, listening_artists=(), cached_releases=()):
    top_artists = [{**card, "isTopListeningArtist": True} for card in _visual_cards(live.get("artists"))]
    live_releases = _visual_cards(live.get("albums"))
    catalog = fallback["albums"] + fallback["moreAlbums"]
    releases = _ordered_releases([*live_releases, *cached_releases, *catalog], listening_artists)
    live_ids = {card["id"] for card in live_releases}
    main_releases = [card for card in releases if card.get("fromListeningArtist") or card["id"] in live_ids]
    albums = (main_releases or releases)[:15]
    artists = top_artists[:12] or fallback["artists"]
    return {
        **fallback,
        "albums": albums,
        "artists": artists,
        "moreAlbums": _additional_cards(albums, releases),
        "moreArtists": _additional_cards(artists, top_artists[12:] + fallback["moreArtists"] + fallback["artists"]),
        "recentlyListened": _dedupe_cards(live["recentlyListened"])[:12] if "recentlyListened" in live else fallback["recentlyListened"],
        "source": "spotify_live_personalized",
        "degraded": not (live_releases and top_artists and "recentlyListened" in live),
    }


def build_db_home(repos, user, seed=None, personal_overlay=None, access_token=None, *, public_inputs):
    """Build home feed exclusively from database (read model fallback)."""
    seed = _home_seed(user["_id"]) if seed is None else seed
    personal_overlay = personal_overlay or _build_personal_home_overlay(repos, user, seed)
    albums = _resolve_rows_for_home(repos, "album", public_inputs["album"], access_token=access_token, max_resolve=4)
    artists = _resolve_rows_for_home(repos, "artist", public_inputs["artist"], access_token=access_token, max_resolve=4)
    top_rated = public_inputs["ranking"]
    ranking_status = {}
    if public_inputs["ranking_unavailable"]:
        ranking_status["topRatedUnavailable"] = True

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
    mixed_albums = _interleave_pools([personal_overlay.get("albums"), albums_with_images], 40, seed)
    mixed_artists = _interleave_pools([personal_overlay.get("artists"), artists_with_images], 40, seed + 5)
    releases = _ordered_releases(mixed_albums, personal_overlay.get("listeningArtists", []))

    return {
        "albums": releases[:20],
        "artists": mixed_artists[:20],
        "recentlyListened": personal_overlay.get("recentlyListened", []),
        "historyVerified": True,
        "moreAlbums": _additional_cards(releases[:20], (personal_overlay.get("moreAlbums") or []) + releases[20:] + albums_with_images),
        "moreArtists": _interleave_pools([personal_overlay.get("moreArtists"), mixed_artists[20:], artists_with_images[20:]], 20, seed + 17),
        "topRated": top_rated,
        **ranking_status,
        "activity": activity,
        "source": "read_model_personalized",
        "degraded": True,
        "mixSeed": seed,
    }


def _shared_app_home(cache, fetch, *, market):
    if not cache:
        return fetch()
    key = f"mobile:home:spotify-app:v3:{market}"
    cooldown_key = SPOTIFY_HOME_BACKOFF_KEY
    release = None
    try:
        cached = cache.get(key)
        if cached is not None:
            return cached
        acquire = getattr(cache, "acquire_build_lock", None)
        if acquire:
            release = acquire(key, wait_seconds=0.25, lease_seconds=15)
            cached = cache.get(key)
            if cached is not None:
                return cached
            if release is None:
                return {"releaseStatus": "unavailable"}
        if cache.get(cooldown_key):
            return {"releaseStatus": "unavailable"}
        data = fetch()
        status = data.get("releaseStatus")
        try:
            if data.get("_retryAfter") and not cache.get(cooldown_key):
                cache.extend_pause(cooldown_key, data["_retryAfter"])
            if status or data.get("albums"):
                cache.set(key, data, ttl=120 if status == "available" else 15)
        except RedisError:
            current_app.logger.debug("Could not cache public Home releases", exc_info=True)
        return data
    except RedisError:
        return fetch()
    finally:
        if release:
            release()


def build_mobile_home(repos, user, identity):
    market = get_catalog_market()
    user_token = get_valid_spotify_token(identity, repos.users)
    cache = get_cache()
    if not user_token and read_regional_discovery(cache, market):
        releases = {"releaseStatus": "available"}
    else:
        releases = _shared_app_home(
            cache, lambda: fetch_spotify_home(get_spotify_app_token(), signed_in=False, market=market), market=market,
        )
    listening = fetch_spotify_home(user_token, signed_in=True, include_releases=False) if user_token else {}
    live = {**releases, **listening}
    has_live_data = bool(live.get("albums") or live.get("artists") or "recentlyListened" in live)
    seed = _home_seed(user["_id"])
    personal = _build_personal_home_overlay(repos, user, seed)
    public_inputs, public_age = get_home_public_inputs(repos, get_cache())
    fallback = build_db_home(
        repos, user, seed=seed, personal_overlay=personal,
        access_token=user_token if not has_live_data else None, public_inputs=public_inputs,
    )
    fallback["_catalogMarket"] = market
    fallback["pendingRatings"] = _rating_suggestions(
        repos, user["_id"], live.get("recentlyListened", personal["ratingPlays"]), personal["ratingCandidates"], personal["recentlyListened"],
    )
    listening_artists = [*(live.get("artists") or []), *personal["listeningArtists"]]
    artist_ids = list(dict.fromkeys(artist["id"] for artist in listening_artists if artist.get("id")))[:10]
    cached_releases = recent_cached_artist_releases(repos, artist_ids)
    # Avoid retrying the whole feed on every request, but refresh a transient
    # ranking failure much sooner than a healthy feed.
    ranking_unavailable = fallback.get("topRatedUnavailable", False)
    # Do not extend the lifetime of a shared snapshot when embedding it.
    ttl = 15 if ranking_unavailable else max(1, (300 if has_live_data else 180) - ceil(public_age))
    if user_token:
        if has_live_data:
            result = _blend_fresh_home_payload(live, fallback, listening_artists, cached_releases)
        elif cached_releases:
            ordered = _ordered_releases([*cached_releases, *fallback["albums"], *fallback["moreAlbums"]], listening_artists)
            result = {**fallback, "albums": ordered[:20], "moreAlbums": ordered[20:40]}
        else:
            result = fallback
        return result, ttl

    market_albums = _ordered_releases(releases.get("albums") or [], [])
    artists = release_artists(releases.get("albums") or [], public_inputs["artist"])
    status = releases.get("releaseStatus", "unavailable")
    result = {
        **fallback,
        "albums": market_albums[:15],
        "artists": artists,
        "moreAlbums": _additional_cards(market_albums[:15], [*market_albums[15:], *fallback["albums"], *fallback["moreAlbums"]]),
        "moreArtists": _additional_cards(artists, [*fallback["artists"], *fallback["moreArtists"]]),
        "artistSource": "market_releases",
        "releaseStatus": status,
        "degraded": status != "available",
        "source": "spotify_market_discovery" if market_albums or artists else fallback["source"],
    }
    return result, min(ttl, 120 if status == "available" else 15)


def _apply_regional_discovery(payload, editorial, market, *, today=None):
    if not editorial or not editorial.get("artists"):
        if market not in EDITORIAL_ARTISTS:
            return payload
        return {
            **payload,
            "albums": [],
            "artists": [],
            "albumSource": "editorial_unavailable",
            "releaseStatus": "unavailable",
            "moreAlbums": [],
            "moreArtists": _additional_cards([], [*payload["artists"], *payload["moreArtists"]]),
        }
    if today is None:
        today = datetime.now(timezone.utc).date()
    daily_seed = today.toordinal()
    recent = editorial.get("recent") or []
    regional_albums = editorial.get("albums") or []
    featured = (recent or _rotate_cards(regional_albums, daily_seed))[:5]
    artists = _rotate_cards(editorial["artists"], daily_seed)[:12]
    return {
        **payload,
        "albums": featured,
        "artists": artists,
        "albumSource": "editorial_releases" if recent else "editorial_catalog",
        "releaseStatus": "available",
        "artistSource": "editorial",
        "moreAlbums": _additional_cards(featured, [*recent, *regional_albums]),
        "moreArtists": _additional_cards(artists, [*payload["artists"], *payload["moreArtists"]]),
    }


@jwt_required()
@rate_limit(120)
def mobile_home():
    started = now_ms()
    repos = get_repositories()
    user = get_session_user(repos)
    if not user:
        return jsonify({"message": "Usuario no encontrado."}), 404
    cache = get_cache()
    market = get_catalog_market()
    cache_key = mobile_home_cache_key(user["_id"], market, cache=cache)
    if not spotify_personal_features_enabled():
        cache_key += ":catalog"
    release = None
    cache_read_ok = bool(cache)
    cache_write_ok = bool(cache)

    def cache_read():
        nonlocal cache_read_ok, cache_write_ok
        if not cache_read_ok:
            return None
        try:
            cached = cache.get(cache_key)
            return cached if isinstance(cached, dict) and cached.get("_catalogMarket") == market else None
        except RedisError:
            cache_read_ok = cache_write_ok = False
            current_app.logger.warning("Home payload cache temporarily unavailable", exc_info=True)
            return None

    def home_response(payload):
        if payload.get("artistSource") == "market_releases":
            payload = _apply_regional_discovery(payload, read_regional_discovery(cache, market), market)
        result = {key: value for key, value in payload.items() if key != "_catalogMarket"}
        result["edition"] = home_edition(market)
        return jsonify(result), 200

    def hit(payload, *, coalesced=False):
        log_perf("mobile_home", duration_ms=elapsed_ms(started), cache_hit=True,
                 coalesced=coalesced, source=payload.get("source"))
        return home_response(payload)

    cached = cache_read()
    if cached is not None:
        return hit(cached)

    try:
        acquire = getattr(cache, "acquire_build_lock", None) if cache_read_ok else None
        if acquire:
            try:
                deadline = time.monotonic() + 0.45
                while True:
                    release = acquire(cache_key, wait_seconds=0, lease_seconds=35)
                    cached = cache_read()
                    if cached is not None:
                        return hit(cached, coalesced=True)
                    remaining = deadline - time.monotonic()
                    if release is not None or remaining <= 0 or not cache_read_ok:
                        break
                    # Readers can return as soon as the winning response is
                    # cached, without serially acquiring and dropping the lock.
                    time.sleep(min(0.025, remaining))
                cache_write_ok = cache_write_ok and release is not None
            except RedisError:
                cache_read_ok = cache_write_ok = False
                current_app.logger.warning("Home cache coalescing temporarily unavailable", exc_info=True)

        payload, ttl = build_mobile_home(repos, user, get_jwt_identity())
        try:
            pending = repos.favorites.pending_for_user(user["_id"])
            if isinstance(pending, list) and pending:
                payload = {**payload, "pendingFavorites": pending}
        except Exception:
            current_app.logger.warning("Home pending favorites unavailable", exc_info=True)
            ttl = min(ttl, 30)

        if cache_write_ok:
            try:
                cache.set(cache_key, {**payload, "_catalogMarket": market}, ttl=ttl)
            except RedisError:
                current_app.logger.warning("Home response could not be cached", exc_info=True)
        log_perf("mobile_home", duration_ms=elapsed_ms(started), cache_hit=False,
                 coalesce_timeout=bool(acquire and release is None), source=payload.get("source"), ttl=ttl)
        return home_response(payload)
    except Exception:
        current_app.logger.exception("Error building mobile home")
        return internal_error("Error al cargar Home.")
    finally:
        if release is not None:
            release()
