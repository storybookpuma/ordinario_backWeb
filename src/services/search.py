import logging

import spotipy
from requests import RequestException

from ..serializers import serialize_public_profile
from ..spotify_integration import get_valid_spotify_token
from .music_catalog import get_spotify_app_token


logger = logging.getLogger(__name__)


def normalize_search_query(query):
    return " ".join((query or "").strip().lower().split())


def entity_search_card(row):
    metadata = row.get("metadata") or {}
    entity_type = row.get("entity_type")
    artists = [part.strip() for part in (row.get("artist") or "").split(",") if part.strip()]
    return {
        "id": row.get("spotify_id"),
        "entityId": row.get("spotify_id"),
        "entityType": entity_type,
        "name": row.get("name"),
        "title": row.get("name"),
        "artist": row.get("artist"),
        "artists": artists,
        "album": row.get("album"),
        "url": row.get("spotify_url"),
        "image": row.get("image"),
        "cover_image": row.get("image"),
        "release_date": metadata.get("release_date"),
        "total_tracks": metadata.get("total_tracks"),
        "genres": metadata.get("genres", []),
        "popularity": metadata.get("popularity", 0),
        "followers": metadata.get("followers", 0),
        "ratingCount": metadata.get("rating_count", 0),
        "favoriteCount": metadata.get("favorite_count", 0),
    }


def rank_search_results(results, query):
    normalized = normalize_search_query(query)
    def score(item):
        name = normalize_search_query(item.get("name") or item.get("title") or "")
        artist = normalize_search_query(item.get("artist") or "")
        exact = 1000 if name == normalized else 0
        prefix = 250 if name.startswith(normalized) else 0
        contains = 80 if normalized in name else 0
        artist_match = 40 if normalized and normalized in artist else 0
        popularity = int(item.get("popularity") or 0)
        ratings = int(item.get("ratingCount") or 0) * 3
        favorites = int(item.get("favoriteCount") or 0) * 2
        return exact + prefix + contains + artist_match + popularity + ratings + favorites
    return sorted(results, key=score, reverse=True)


def spotify_search_results(search_type, query, limit, access_token, *, offset=0):
    if not access_token or offset > 1000:
        return []
    spotify_type = {"song": "track", "album": "album", "artist": "artist"}[search_type]
    sp = spotipy.Spotify(auth=access_token, requests_timeout=8)
    items = []
    while len(items) < limit and offset <= 1000:
        page_size = min(10, limit - len(items))
        results = sp.search(q=query, type=spotify_type, limit=page_size, offset=offset)
        page = results.get(f"{spotify_type}s") or {}
        page_items = page.get("items") or []
        items.extend(page_items)
        if not page_items or not page.get("next"):
            break
        offset += len(page_items)
    cards = []
    for item in items:
        if not item:
            continue
        if search_type == "song":
            album = item.get("album") or {}
            artists = item.get("artists") or []
            artist_names = [artist.get("name") for artist in artists if artist.get("name")]
            cards.append({
                "id": item.get("id"),
                "entityId": item.get("id"),
                "entityType": "song",
                "name": item.get("name"),
                "title": item.get("name"),
                "artists": artist_names,
                "artist": ", ".join(artist_names),
                "album": album.get("name"),
                "cover_image": (album.get("images") or [{}])[0].get("url"),
                "image": (album.get("images") or [{}])[0].get("url"),
                "url": (item.get("external_urls") or {}).get("spotify"),
                "preview_url": item.get("preview_url"),
            })
        elif search_type == "album":
            artists = item.get("artists") or []
            artist_names = [artist.get("name") for artist in artists if artist.get("name")]
            cards.append({
                "id": item.get("id"),
                "entityId": item.get("id"),
                "entityType": "album",
                "name": item.get("name"),
                "title": item.get("name"),
                "artist": ", ".join(artist_names),
                "artists": artist_names,
                "release_date": item.get("release_date"),
                "total_tracks": item.get("total_tracks"),
                "cover_image": (item.get("images") or [{}])[0].get("url"),
                "image": (item.get("images") or [{}])[0].get("url"),
                "url": (item.get("external_urls") or {}).get("spotify"),
            })
        else:
            cards.append({
                "id": item.get("id"),
                "entityId": item.get("id"),
                "entityType": "artist",
                "name": item.get("name"),
                "genres": item.get("genres") or [],
                "popularity": item.get("popularity", 0),
                "followers": (item.get("followers") or {}).get("total", 0),
                "image": (item.get("images") or [{}])[0].get("url"),
                "url": (item.get("external_urls") or {}).get("spotify"),
            })
    return [card for card in cards if card.get("id") and card.get("name")]


def upsert_search_cards(music_entities, search_type, cards):
    payloads = {}
    for card in cards:
        metadata = {
            "release_date": card.get("release_date"),
            "total_tracks": card.get("total_tracks"),
            "genres": card.get("genres") or [],
            "popularity": card.get("popularity", 0),
            "followers": card.get("followers", 0),
            "preview_url": card.get("preview_url"),
        }
        entity_id = card["id"]
        payloads.setdefault(entity_id, {
            "entity_type": search_type,
            "spotify_id": entity_id,
            "name": card.get("name"),
            "image": card.get("image") or card.get("cover_image"),
            "artist": card.get("artist"),
            "album": card.get("album"),
            "spotify_url": card.get("url"),
            "metadata": {k: v for k, v in metadata.items() if v not in (None, [], "")},
        })
    if payloads:
        music_entities.insert_search_cards(list(payloads.values()))


def search_profiles(users, cache, query, limit, offset, current_user):
    cache_key = f"search:v3:profile-candidates:{query}:{limit}:{offset}"
    candidates = cache.get(cache_key)
    if candidates is None:
        candidates = []
        for user in users.search_profiles(query, limit, offset):
            profile = serialize_public_profile(user)
            profile["counts"] = {
                "followers": user.get("followerCount", len(user.get("followers", []) or [])),
                "following": user.get("followingCount", len(user.get("following", []) or [])),
            }
            candidates.append(profile)
        cache.set(cache_key, candidates, ttl=90)

    current_following = {str(user_id) for user_id in current_user.get("following", [])}
    blocked_user_ids = users.blocked_user_ids(current_user["_id"])
    return [
        {**profile, "isFollowing": profile["id"] in current_following}
        for profile in candidates if profile["id"] not in blocked_user_ids
    ]


def search_catalog(repos, cache, search_type, query, limit, offset, *, user_id, identity):
    search_key = f"{search_type}:{query}:{limit}:{offset}"
    catalog_key = f"search:v4:catalog:{search_key}"
    account_key = f"search:v4:account:{user_id}:{search_key}"
    for key in (catalog_key, account_key):
        cached = cache.get(key)
        if cached is not None:
            return cached

    db_rows = repos.music_entities.search(search_type, query, limit=limit, offset=offset)
    db_results = [entity_search_card(row) for row in db_rows]
    db_results = [item for item in db_results if item.get("id") and item.get("name")]
    source = "read_model"
    results = db_results[:limit]

    catalog_complete = len(results) == limit
    cacheable = True
    if not catalog_complete:
        try:
            access_token = get_valid_spotify_token(identity, repos.users) or get_spotify_app_token()
            spotify_results = spotify_search_results(search_type, query, limit, access_token, offset=offset)
            cacheable = bool(access_token)
        except (spotipy.exceptions.SpotifyException, RequestException):
            logger.warning("Spotify search unavailable; serving local results", exc_info=True)
            spotify_results = []
            cacheable = False

        seen = {item["id"] for item in results}
        for item in spotify_results:
            if item["id"] not in seen:
                seen.add(item["id"])
                results.append(item)
                if len(results) == limit:
                    break
        if spotify_results:
            try:
                upsert_search_cards(repos.music_entities, search_type, spotify_results)
            except RequestException:
                logger.warning("Could not hydrate local search catalog", exc_info=True)
            source = "hybrid" if db_results else "spotify_live"

    legacy_key = {"song": "tracks", "album": "albums", "artist": "artists"}[search_type]
    results = rank_search_results(results, query)
    payload = {"type": search_type, "results": results, legacy_key: results, "source": source}
    if cacheable:
        cache.set(catalog_key if catalog_complete else account_key, payload, ttl=300)
    return payload
