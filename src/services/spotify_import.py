from collections import Counter
from datetime import datetime, timezone
from io import BytesIO
import json
import sqlite3
import zipfile

import ijson


MAX_IMPORT_FILES = 40
MAX_UNCOMPRESSED_BYTES = 220 * 1024 * 1024
SIGNAL_CHUNK_SIZE = 750
ENTITY_CHUNK_SIZE = 500


class DiskCounter:
    """Exact summary counts without retaining every unique track/artist in RAM."""

    def __init__(self, connection, kind):
        self.connection = connection
        self.kind = kind

    def add(self, key, value):
        self.connection.execute(
            "insert into counts(kind, key, value) values (?, ?, ?) "
            "on conflict(kind, key) do update set value = value + excluded.value",
            (self.kind, json.dumps(key), value),
        )

    def most_common(self, limit):
        rows = self.connection.execute(
            "select key, value from counts where kind = ? order by value desc, key limit ?",
            (self.kind, limit),
        )
        return [(json.loads(key), value) for key, value in rows]


def spotify_track_id(uri):
    if not uri or not isinstance(uri, str) or not uri.startswith("spotify:track:"):
        return None
    return uri.rsplit(":", 1)[-1]


def parse_timestamp(value):
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None


def signal_strength(ms_played, skipped):
    minutes = max(0, int(ms_played or 0)) / 60000
    base = min(1, minutes / 4)
    if skipped:
        base *= 0.35
    return round(max(0.05, base), 4)


def safe_zip_json_entries(file_bytes):
    source = BytesIO(file_bytes) if isinstance(file_bytes, bytes) else file_bytes
    with zipfile.ZipFile(source) as archive:
        entries = [entry for entry in archive.infolist() if entry.filename.endswith(".json")]
        if len(entries) > MAX_IMPORT_FILES:
            raise ValueError("El archivo ZIP contiene demasiados JSON.")
        total_size = sum(entry.file_size for entry in entries)
        if total_size > MAX_UNCOMPRESSED_BYTES:
            raise ValueError("El historial de Spotify es demasiado grande.")
        for entry in entries:
            if entry.filename.startswith("/") or ".." in entry.filename.split("/"):
                raise ValueError("El ZIP contiene rutas inválidas.")
            if "Streaming_History_Audio" not in entry.filename:
                continue
            with archive.open(entry) as entry_stream:
                yield entry.filename, entry_stream


def json_file_entries(filename, file_bytes):
    yield filename or "spotify-history.json", BytesIO(file_bytes) if isinstance(file_bytes, bytes) else file_bytes


def iter_history_items(filename, file_bytes):
    stream = BytesIO(file_bytes) if isinstance(file_bytes, bytes) else file_bytes
    # ZipExtFile supports peek; other seekable uploads can rewind after reading.
    prefix = stream.peek(4096) if hasattr(stream, "peek") else stream.read(4096)
    if not hasattr(stream, "peek"):
        stream.seek(0)
    if not prefix.lstrip().startswith(b"["):
        raise ValueError(f"{filename} no contiene un historial válido.")
    try:
        for item in ijson.items(stream, "item"):
            if isinstance(item, dict):
                yield item
    except (ijson.JSONError, UnicodeDecodeError) as exc:
        raise ValueError(f"No se pudo leer {filename}.") from exc


def import_spotify_history(repos, user_id, *, filename, file_bytes, mode="replace"):
    if mode not in ("replace", "merge"):
        raise ValueError("Modo de importación inválido.")
    if filename and filename.lower().endswith(".zip"):
        entries = safe_zip_json_entries(file_bytes)
        source_type = "spotify_extended_streaming_history_zip"
    elif filename and filename.lower().endswith(".json"):
        entries = json_file_entries(filename, file_bytes)
        source_type = "spotify_extended_streaming_history_json"
    else:
        raise ValueError("Sube un archivo .zip o .json de Spotify.")

    batch = repos.spotify_import_batches.create(user_id, filename or "spotify-import", source_type)
    batch_id = batch.get("id") or batch.get("_id")

    processed = 0
    skipped = 0
    total_ms = 0
    years = Counter()
    # Empty SQLite filename creates an on-disk temporary DB, removed on close.
    summary_db = sqlite3.connect("")
    summary_db.execute("pragma cache_size = -4096")
    summary_db.execute("create table counts(kind text, key text, value integer, primary key(kind,key))")
    tracks = DiskCounter(summary_db, "tracks")
    artists = DiskCounter(summary_db, "artists")
    albums = DiskCounter(summary_db, "albums")
    platforms = Counter()
    signals = []
    entities = {}
    publishing = False

    try:
        repos.spotify_import_batches.mark_processing(batch_id)
        for entry_name, entry_bytes in entries:
            for item in iter_history_items(entry_name, entry_bytes):
                spotify_id = spotify_track_id(item.get("spotify_track_uri"))
                track_name = item.get("master_metadata_track_name")
                artist_name = item.get("master_metadata_album_artist_name")
                album_name = item.get("master_metadata_album_album_name")
                occurred_at = parse_timestamp(item.get("ts"))
                if not spotify_id or not track_name or not occurred_at:
                    skipped += 1
                    continue

                ms_played = int(item.get("ms_played") or 0)
                was_skipped = bool(item.get("skipped"))
                total_ms += ms_played
                years[occurred_at.year] += ms_played
                tracks.add((spotify_id, track_name, artist_name or ""), ms_played)
                if artist_name:
                    artists.add(artist_name, ms_played)
                if album_name:
                    albums.add((album_name, artist_name or ""), ms_played)
                if item.get("platform"):
                    platforms[item.get("platform")] += 1

                entities[("song", spotify_id)] = {
                    "entity_type": "song",
                    "spotify_id": spotify_id,
                    "name": track_name,
                    "artist": artist_name,
                    "album": album_name,
                    "spotify_url": f"https://open.spotify.com/track/{spotify_id}",
                    "metadata": {
                        "spotifyId": spotify_id,
                        "name": track_name,
                        "artist": artist_name,
                        "album": album_name,
                    },
                }
                signals.append({
                    "user_id": str(user_id),
                    "source": "spotify_import",
                    "signal_type": "imported_play",
                    "entity_type": "song",
                    "entity_id": spotify_id,
                    "spotify_id": spotify_id,
                    "strength": signal_strength(ms_played, was_skipped),
                    "occurred_at": occurred_at.isoformat(),
                    "metadata": {
                        "spotifyId": spotify_id,
                        "name": track_name,
                        "artist": artist_name,
                        "album": album_name,
                        "msPlayed": ms_played,
                        "skipped": was_skipped,
                        "platform": item.get("platform"),
                        "reasonStart": item.get("reason_start"),
                        "reasonEnd": item.get("reason_end"),
                        "shuffle": item.get("shuffle"),
                        "offline": item.get("offline"),
                    },
                    "import_batch_id": batch_id,
                })
                processed += 1

                if len(signals) >= SIGNAL_CHUNK_SIZE:
                    repos.music_signals.stage_import(signals)
                    signals = []
                if len(entities) >= ENTITY_CHUNK_SIZE:
                    repos.music_entities.upsert_many(list(entities.values()))
                    entities = {}

        if signals:
            repos.music_signals.stage_import(signals)
        if entities:
            repos.music_entities.upsert_many(list(entities.values()))

        if mode == "replace" and processed == 0:
            raise ValueError("El archivo no contiene reproducciones válidas; el historial anterior se conserva.")
        summary = build_import_summary(processed, skipped, total_ms, years, tracks, artists, albums, platforms)
        publishing = True
        repos.spotify_import_batches.finish_import(user_id, batch_id, processed, summary, replace=mode == "replace")
        return {"batchId": batch_id, "processed": processed, "skipped": skipped, "summary": summary}
    except Exception as exc:
        # An RPC timeout does not tell us whether Postgres committed. Never remove
        # the new signals after attempting publication: doing so could erase the
        # only valid history if the transaction actually succeeded.
        if publishing:
            raise
        # Before publication it is safe to discard the staged rows.
        try:
            repos.music_signals.delete_import_batch(user_id, batch_id)
            repos.spotify_import_batches.fail(batch_id, str(exc))
        except Exception:
            pass  # Preserve the original error; failed batches can be cleaned later.
        raise
    finally:
        summary_db.close()


def build_import_summary(processed, skipped, total_ms, years, tracks, artists, albums, platforms):
    def hours(ms):
        return round(ms / 3600000, 1)

    return {
        "processedPlays": processed,
        "skippedRows": skipped,
        "totalMs": total_ms,
        "totalHours": hours(total_ms),
        "activeYears": len(years),
        "topYears": [{"year": year, "hours": hours(ms)} for year, ms in years.most_common(8)],
        "topTracks": [
            {"spotifyId": spotify_id, "name": name, "artist": artist, "hours": hours(ms)}
            for (spotify_id, name, artist), ms in tracks.most_common(12)
        ],
        "topArtists": [{"name": name, "hours": hours(ms)} for name, ms in artists.most_common(12)],
        "topAlbums": [
            {"name": name, "artist": artist, "hours": hours(ms)}
            for (name, artist), ms in albums.most_common(12)
        ],
        "platforms": [{"name": name, "count": count} for name, count in platforms.most_common(8)],
        "importedAt": datetime.now(timezone.utc).isoformat(),
    }
