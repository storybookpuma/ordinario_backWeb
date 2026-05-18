from collections import Counter, defaultdict
from datetime import datetime, timezone


def _parse_dt(value):
    if isinstance(value, datetime):
        return value
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None


def _hours(value):
    return round(float(value or 0), 1)


def _item_key(entity_type, entity_id):
    return f"{entity_type}:{entity_id}"


def _entity_item(signal):
    metadata = signal.get("metadata") or {}
    entity_type = signal.get("entity_type") or signal.get("entityType")
    entity_id = signal.get("entity_id") or signal.get("entityId") or signal.get("spotify_id")
    return {
        "entityType": entity_type,
        "entityId": entity_id,
        "spotifyId": signal.get("spotify_id") or metadata.get("spotifyId"),
        "name": metadata.get("name") or metadata.get("album") or entity_id,
        "artist": metadata.get("artist"),
        "album": metadata.get("album"),
    }


def build_taste_profile(repos, user):
    user_id = user["_id"]
    latest_import = repos.spotify_import_batches.latest_completed_for_user(user_id)
    import_summary = (latest_import or {}).get("summary") or {}
    songbox_signals = repos.music_signals.list_for_user(user_id, limit=2000, source="songbox")
    api_signals = repos.music_signals.list_for_user(user_id, limit=2000, source="spotify_api")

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
    songbox_items = {}
    spotify_items = {}
    rating_values = []
    low_rated_heavy_listens = []

    for signal in api_signals + songbox_signals:
        source = signal.get("source")
        signal_type = signal.get("signal_type") or signal.get("signalType")
        metadata = signal.get("metadata") or {}
        strength = float(signal.get("strength") or 0)
        source_counts[source] += 1

        artist = metadata.get("artist")
        if artist:
            multiplier = 1.0
            if source == "songbox" and signal_type == "rating":
                multiplier = 2.5
                rating_values.append(float(metadata.get("rating") or 0))
            elif source == "songbox" and signal_type == "review":
                multiplier = 3.0
            elif source == "songbox" and signal_type == "favorite":
                multiplier = 2.2
            elif signal_type in ("saved_track", "saved_album", "followed_artist"):
                multiplier = 1.5
            weighted_artists[artist] += strength * multiplier

            occurred_at = _parse_dt(signal.get("occurred_at") or signal.get("occurredAt"))
            if occurred_at and (datetime.now(timezone.utc) - occurred_at).days <= 180:
                current_artists[artist] += strength * multiplier

        for genre in metadata.get("genres") or []:
            genre_counts[genre] += 1

        item = _entity_item(signal)
        key = _item_key(item.get("entityType"), item.get("spotifyId") or item.get("entityId"))
        if source == "songbox":
            songbox_items[key] = item
        elif source == "spotify_api":
            spotify_items[key] = item

    import_track_map = {
        _item_key("song", item.get("spotifyId")): {"entityType": "song", "entityId": item.get("spotifyId"), **item}
        for item in import_summary.get("topTracks", [])
        if item.get("spotifyId")
    }
    spotify_items.update(import_track_map)

    core_taste_items = []
    for key, item in songbox_items.items():
        if key in spotify_items:
            core_taste_items.append({**item, "reason": "Appears in both SongBox intent and Spotify listening."})
        if len(core_taste_items) >= 8:
            break

    rated_ids = set(songbox_items.keys())
    unrated_obsessions = [item for key, item in import_track_map.items() if key not in rated_ids][:8]

    average_rating = round(sum(rating_values) / len(rating_values), 2) if rating_values else 0
    rating_bias = {
        "averageRating": average_rating,
        "ratingCount": len(rating_values),
        "label": "generous" if average_rating >= 8 else "selective" if average_rating and average_rating < 6.5 else "balanced",
    }

    imported_tracks = len(import_track_map)
    overlap = len(set(import_track_map.keys()).intersection(rated_ids))
    songbox_vs_spotify_score = {
        "overlapCount": overlap,
        "importedTopTrackSample": imported_tracks,
        "ratedOrReviewedSample": len(rated_ids),
        "alignmentPercent": round((overlap / imported_tracks) * 100, 1) if imported_tracks else 0,
    }

    skip_count = 0
    long_play_count = 0
    for signal in repos.music_signals.list_for_user(user_id, limit=3000, source="spotify_import", signal_type="imported_play"):
        metadata = signal.get("metadata") or {}
        if metadata.get("skipped"):
            skip_count += 1
        if int(metadata.get("msPlayed") or 0) >= 120000:
            long_play_count += 1
    skip_listen_contrast = {
        "skipCountSample": skip_count,
        "longPlayCountSample": long_play_count,
        "skipRateSample": round((skip_count / max(1, skip_count + long_play_count)) * 100, 1),
        "unratedObsessions": unrated_obsessions,
        "lowRatedHeavyListens": low_rated_heavy_listens,
    }

    current_top_artists = [
        {"name": name, "score": round(score, 3)}
        for name, score in sorted(current_artists.items(), key=lambda item: item[1], reverse=True)[:10]
    ] or [
        {"name": name, "score": round(score, 3)}
        for name, score in sorted(weighted_artists.items(), key=lambda item: item[1], reverse=True)[:10]
    ]

    inferred_genres = [{"name": name, "count": count} for name, count in genre_counts.most_common(10)]
    insights = build_insights(historical_top_artists, current_top_artists, unrated_obsessions, core_taste_items, era_summary)

    now = datetime.now(timezone.utc).isoformat()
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
        "computed_at": now,
        "updated_at": now,
    }


def build_insights(historical_artists, current_artists, unrated_obsessions, core_items, era_summary):
    insights = []
    historical = historical_artists[0]["name"] if historical_artists else None
    current = current_artists[0]["name"] if current_artists else None
    if historical and current and historical != current:
        insights.append({
            "title": "Spotify vs SongBox",
            "body": f"Tu Spotify histórico dice {historical}, pero tus señales recientes de SongBox apuntan a {current}.",
        })
    elif historical:
        insights.append({"title": "Core artist", "body": f"{historical} sigue apareciendo como uno de tus ejes musicales."})
    if unrated_obsessions:
        item = unrated_obsessions[0]
        insights.append({"title": "Unrated obsession", "body": f"Escuchaste mucho {item.get('name')}, pero todavía no la calificaste en SongBox."})
    if core_items:
        item = core_items[0]
        insights.append({"title": "Core taste", "body": f"{item.get('name')} aparece tanto en tu escucha como en tus señales SongBox."})
    years = era_summary.get("topYears") or []
    if len(years) >= 2:
        insights.append({"title": "Era shift", "body": f"Tu etapa {years[0].get('year')} domina el archivo, seguida por {years[1].get('year')}."})
    return insights[:6]


def recompute_taste_profile(repos, user):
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
