"""Shared Taste Wall read model with two deliberately compatible item shapes."""

from collections import Counter

from ..utils.timestamp_cursor import encode_timestamp_cursor


_ERAS = {"song": "Track diary era", "album": "Album mode", "artist": "Artist deep-dive era"}


def _normalized(signal):
    return {
        "source": signal.get("source"),
        "signalType": signal.get("signalType") or signal.get("signal_type"),
        "entityType": signal.get("entityType") or signal.get("entity_type"),
        "entityId": signal.get("entityId") or signal.get("entity_id"),
        "spotifyId": signal.get("spotifyId") or signal.get("spotify_id"),
        "strength": float(signal.get("strength") or 0),
        "metadata": signal.get("metadata") or {},
    }


def _item(signal, *, profile_preview):
    metadata = signal["metadata"]
    name = metadata.get("name")
    if profile_preview:
        name = name or metadata.get("album")
    item = {
        "entityType": signal["entityType"],
        "entityId": signal["entityId"] or signal["spotifyId"],
        "name": name or signal["entityId"],
        "image": metadata.get("image"),
        "artist": metadata.get("artist"),
        "source": signal["source"],
        "signalType": signal["signalType"],
    }
    if not profile_preview:
        item["strength"] = signal["strength"]
    return item


def _select_items(signals, limit, *, profile_preview):
    items = []
    seen = set()
    for signal in signals:
        kind = signal["entityType"]
        # Keep the existing dedupe by SongBox entity ID even for historical rows
        # that only have a Spotify ID; projection uses the fallback separately.
        key = f"{kind}:{signal['entityId']}"
        if kind not in _ERAS or key in seen:
            continue
        seen.add(key)
        items.append(_item(signal, profile_preview=profile_preview))
        if len(items) == limit:
            break
    return items


def build_taste_wall_payload(repos, user_id, *, limit=50, cursor=None, profile_preview=False):
    rows = repos.music_signals.recent_for_user_cursor(user_id, limit=limit + 1, cursor=cursor)
    page = rows[:limit]
    signals = [_normalized(row) for row in page]
    types = Counter(signal["entityType"] for signal in signals if signal["entityType"] in _ERAS)
    top_type = types.most_common(1)[0][0] if types else None
    by_strength = sorted(signals, key=lambda signal: signal["strength"], reverse=True)
    next_cursor = encode_timestamp_cursor(page[-1]["occurred_at"], page[-1]["id"]) if len(rows) > limit and page else None
    return {
        "currentEra": _ERAS.get(top_type, "Building a taste archive"),
        "totalSignals": len(signals),
        "dominantType": top_type.capitalize() + "s" if top_type else "None yet",
        "pinnedItems": _select_items(by_strength, 4, profile_preview=profile_preview),
        "recentItems": _select_items(signals, 6, profile_preview=profile_preview),
        "sourceCounts": dict(Counter(signal["source"] for signal in signals if signal["source"])),
        "nextCursor": next_cursor,
        "hasMore": bool(next_cursor),
    }
