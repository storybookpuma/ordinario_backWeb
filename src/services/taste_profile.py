from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone


from flask import has_app_context

from ..spotify_integration import spotify_personal_features_enabled


_EMPTY_TIME = datetime.min.replace(tzinfo=timezone.utc)
_ENTITY_TYPES = {"song", "album", "artist"}
_STATE_COLUMNS = "id,entity_type,entity_id,name,artist,created_at"


def _parse_dt(value):
    if not value:
        return None
    try:
        parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return None


def _item_key(entity_type, entity_id):
    return (entity_type, str(entity_id)) if entity_type in _ENTITY_TYPES and entity_id else None


def _row_key(row):
    return _item_key(row.get("entity_type"), row.get("entity_id") or row.get("spotify_id"))


def _newness(row):
    stamp = row.get("updated_at") or row.get("created_at") or row.get("occurred_at")
    return (_parse_dt(stamp) or _EMPTY_TIME, str(row.get("id") or ""))


def _current_rows(repository, user_id, columns):
    """Read all owned rows without depending on PostgREST's default result cap."""
    filters = {}
    while True:
        rows = repository.client.select(
            repository.table, user_id=str(user_id), columns=columns,
            limit=500, order="id.asc", **filters,
        )
        if not rows:
            return
        yield from rows
        filters["id_gt"] = rows[-1]["id"]


def _latest_rows(rows):
    latest = {}
    for row in rows:
        key = _row_key(row)
        if key is not None and (key not in latest or _newness(row) > _newness(latest[key])):
            latest[key] = row
    return latest


def _row_item(key, row, *, spotify=False):
    metadata = row.get("metadata") or {}
    return {
        "entityType": key[0],
        "entityId": key[1],
        "spotifyId": row.get("spotify_id") or metadata.get("spotifyId") or (key[1] if spotify else None),
        "name": row.get("name") or metadata.get("name") or metadata.get("album"),
        "artist": row.get("artist") or metadata.get("artist"),
        "album": metadata.get("album"),
    }


def _preference_details(key, rows, fallback):
    # The newest current source wins. Older/Spotify information is only a
    # fallback for missing display metadata, not a source of current ratings.
    item = {"entityType": key[0], "entityId": key[1], "spotifyId": None, "name": None, "artist": None, "album": None}
    for row in sorted(rows, key=_newness, reverse=True):
        for field, value in _row_item(key, row).items():
            if not item[field] and value:
                item[field] = value
    for field in ("spotifyId", "name", "artist", "album"):
        if not item[field] and fallback:
            item[field] = fallback.get(field)
    item["name"] = item["name"] or key[1]
    return item


def _artist_name(item):
    artist = item.get("artist")
    if not artist and item.get("entityType") == "artist" and item.get("name") != item.get("entityId"):
        artist = item.get("name")
    return artist


def build_taste_profile(repos, user):
    user_id = user["_id"]
    now = datetime.now(timezone.utc)
    recent_since = now - timedelta(days=180)
    latest_import = repos.spotify_import_batches.latest_completed_for_user(user_id)
    import_summary = (latest_import or {}).get("summary") or {}
    api_signals = repos.music_signals.list_for_user(user_id, limit=2000, source="spotify_api")

    ratings = _latest_rows(_current_rows(repos.ratings, user_id, _STATE_COLUMNS + ",rating"))
    favorites = _latest_rows(_current_rows(repos.favorites, user_id, _STATE_COLUMNS))
    reviews = _latest_rows(_current_rows(
        repos.reviews, user_id, "id,entity_type,entity_id,spotify_id,review_text,created_at,updated_at",
    ))
    rating_values = [float(row["rating"]) for row in ratings.values()]
    rated_songs = {key for key in ratings if key[0] == "song"}
    rated_or_reviewed_songs = rated_songs | {key for key in reviews if key[0] == "song"}

    historical_top_artists = import_summary.get("topArtists", [])[:10]
    obsession_tracks = import_summary.get("topTracks", [])[:10]
    era_summary = {
        "topYears": import_summary.get("topYears", [])[:8],
        "activeYears": import_summary.get("activeYears", 0),
        "totalHours": import_summary.get("totalHours", 0),
        "processedPlays": import_summary.get("processedPlays", 0),
    }

    source_counts = Counter()
    weighted_artists = defaultdict(float)
    current_artists = defaultdict(float)
    genre_counts = Counter()
    spotify_items = {}

    def weigh(item, strength, row):
        artist = _artist_name(item)
        if artist and strength:
            weighted_artists[artist] += strength
            recent = _newness(row)[0]
            if recent_since <= recent <= now:
                current_artists[artist] += strength

    # Spotify play/events still describe activity; use newest row for display
    # metadata only. Distinct plays still count toward listening weight.
    for signal in sorted(api_signals, key=_newness, reverse=True):
        key = _row_key(signal)
        if key is None:
            continue
        metadata = signal.get("metadata") or {}
        kind = signal.get("signal_type")
        item = _row_item(key, signal, spotify=True)
        source_counts["spotify_api"] += 1
        multiplier = 1.5 if kind in ("saved_track", "saved_album", "followed_artist") else 1.0
        weigh(item, multiplier * float(signal.get("strength") or 0), signal)
        genre_counts.update(metadata.get("genres") or [])
        spotify_items.setdefault(key, item)

    import_track_map = {}
    for track in import_summary.get("topTracks") or []:
        key = _item_key("song", track.get("spotifyId"))
        if key:
            # Imported toplists are already ordered by listening time.
            import_track_map.setdefault(key, {**track, "entityType": "song", "entityId": key[1]})
    for key, track in import_track_map.items():
        spotify_items.setdefault(key, track)

    user_items = {}
    collections = ((ratings, "rating"), (favorites, "favorite"), (reviews, "review"))
    for collection, kind in collections:
        for key, row in collection.items():
            if key in spotify_items:
                user_items.setdefault(key, []).append(row)
            source_counts["songbox"] += 1
            if kind == "rating":
                strength = 2.5 * float(row["rating"]) / 10
            elif kind == "favorite":
                strength = 2.2 * 0.85
            else:
                strength = 3 * min(1.0, max(0.35, len((row.get("review_text") or "").strip()) / 800))
            # Catalog metadata may fill a missing artist for a verified matching
            # item, but it never creates a rating/review/favorite of its own.
            item = _preference_details(key, [row], spotify_items.get(key))
            weigh(item, strength, row)

    core_taste_items = []
    for key, rows in sorted(user_items.items(), key=lambda pair: (max(map(_newness, pair[1])), pair[0]), reverse=True):
        item = _preference_details(key, rows, spotify_items[key])
        core_taste_items.append({**item, "reason": "Appears in both SongBox intent and Spotify activity."})
        if len(core_taste_items) >= 8:
            break
    unrated_obsessions = [item for key, item in import_track_map.items() if key not in rated_songs][:8]

    average_rating = round(sum(rating_values) / len(rating_values), 2) if rating_values else 0
    rating_bias = {
        "averageRating": average_rating,
        "ratingCount": len(rating_values),
        "ratedSongCount": len(rated_songs),
        "label": "generous" if average_rating >= 8 else "selective" if average_rating and average_rating < 6.5 else "balanced",
    }

    imported_tracks = len(import_track_map)
    overlap = len(import_track_map.keys() & rated_songs)
    songbox_vs_spotify_score = {
        "overlapCount": overlap,
        "importedTopTrackSample": imported_tracks,
        "ratedOrReviewedSample": len(rated_or_reviewed_songs),
        "alignmentPercent": round((overlap / imported_tracks) * 100, 1) if imported_tracks else 0,
    }

    import_sample = repos.music_signals.list_for_user(user_id, limit=3000, source="spotify_import", signal_type="imported_play")
    skip_count = 0
    reported_skips = 0
    long_play_count = 0
    for signal in import_sample:
        metadata = signal.get("metadata") or {}
        skipped = metadata.get("skipped")
        if isinstance(skipped, bool):
            reported_skips += 1
            skip_count += int(skipped)
        if int(metadata.get("msPlayed") or 0) >= 120000:
            long_play_count += 1
    skip_listen_contrast = {
        "skipCountSample": skip_count,
        "longPlayCountSample": long_play_count,
        "skipRateSample": round(skip_count * 100 / reported_skips, 1) if reported_skips else 0,
        "unratedObsessions": unrated_obsessions,
        "lowRatedHeavyListens": [],
    }

    current_top_artists = [
        {"name": name, "score": round(score, 3)}
        for name, score in sorted((current_artists or weighted_artists).items(), key=lambda item: (-item[1], item[0]))[:10]
    ]
    inferred_genres = [{"name": name, "count": count} for name, count in sorted(genre_counts.items(), key=lambda item: (-item[1], item[0]))[:10]]
    insights = build_insights(historical_top_artists, current_top_artists, unrated_obsessions, core_taste_items, era_summary)

    return {
        "historical_top_artists": historical_top_artists,
        "current_top_artists": current_top_artists,
        "inferred_genres": inferred_genres,
        "obsession_tracks": obsession_tracks,
        "rating_bias": rating_bias,
        "skip_listen_contrast": skip_listen_contrast,
        "songbox_vs_spotify_score": songbox_vs_spotify_score,
        "core_taste_items": core_taste_items,
        "era_summary": era_summary,
        "insights": insights,
        "source_counts": dict(source_counts),
        "computed_at": now.isoformat(),
        "updated_at": now.isoformat(),
    }


def build_insights(historical_artists, current_artists, unrated_obsessions, core_items, era_summary):
    insights = []
    historical = historical_artists[0]["name"] if historical_artists else None
    current = current_artists[0]["name"] if current_artists else None
    if historical and current and historical != current:
        insights.append({
            "title": "Spotify vs SongBox",
            "body": f"Tu Spotify histórico dice {historical}, pero tus señales recientes apuntan a {current}.",
        })
    elif historical:
        insights.append({"title": "Core artist", "body": f"{historical} sigue apareciendo como uno de tus ejes musicales."})
    if unrated_obsessions:
        item = unrated_obsessions[0]
        insights.append({"title": "Unrated obsession", "body": f"Escuchaste mucho {item.get('name')}, pero todavía no la calificaste en SongBox."})
    if core_items:
        item = core_items[0]
        insights.append({"title": "Core taste", "body": f"{item.get('name')} aparece tanto en tu actividad de Spotify como en tus señales SongBox."})
    years = era_summary.get("topYears") or []
    if len(years) >= 2:
        insights.append({"title": "Era shift", "body": f"Tu etapa {years[0].get('year')} domina el archivo, seguida por {years[1].get('year')}."})
    return insights[:6]


def recompute_taste_profile(repos, user):
    if has_app_context() and not spotify_personal_features_enabled():
        return None
    profile = build_taste_profile(repos, user)
    saved = repos.taste_profiles.upsert_for_user(user["_id"], profile)
    repos.users.update_by_id(user["_id"], {"$set": {"last_taste_profile_computed_at": profile["computed_at"]}})
    return saved


def safe_recompute_taste_profile(repos, user, logger=None):
    try:
        return recompute_taste_profile(repos, user)
    except Exception:
        if logger:
            logger.exception("Failed to recompute taste profile")
        return None
