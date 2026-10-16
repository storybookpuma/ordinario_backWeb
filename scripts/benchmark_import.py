"""Synthetic import smoke benchmark: no network, no real users, no persisted data."""
import argparse
import json
import os
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace

from src.services.spotify_import import import_spotify_history


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plays", type=int, default=10000)
    args = parser.parse_args()
    if not 1 <= args.plays <= 1000000:
        parser.error("plays must be between 1 and 1000000")
    staged = 0
    # ru_maxrss may inherit a high-water mark from the launcher; sample Linux RSS
    # directly instead and clearly report this as a sampled, not absolute, peak.
    def rss_kib():
        return int(Path('/proc/self/statm').read_text().split()[1]) * os.sysconf('SC_PAGE_SIZE') // 1024

    peak_rss = rss_kib()

    def stage(rows):
        nonlocal staged, peak_rss
        staged += len(rows)
        peak_rss = max(peak_rss, rss_kib())

    def finish(_user, _batch, processed, _summary, **_kwargs):
        if processed != staged:
            raise AssertionError("Dropped import records")

    repos = SimpleNamespace(
        music_signals=SimpleNamespace(stage_import=stage, delete_import_batch=lambda *_: None),
        music_entities=SimpleNamespace(upsert_many=lambda *_: None),
        spotify_import_batches=SimpleNamespace(
            create=lambda *_: {"id": "synthetic"}, mark_processing=lambda *_: None,
            finish_import=finish, fail=lambda *_: None,
        ),
    )
    with tempfile.TemporaryFile() as stream:
        stream.write(b"[")
        for index in range(args.plays):
            if index:
                stream.write(b",")
            stream.write(json.dumps({
                "spotify_track_uri": f"spotify:track:synthetic{index}",
                "master_metadata_track_name": f"Track {index}",
                "master_metadata_album_artist_name": f"Artist {index}",
                "ts": "2025-01-01T00:00:00Z", "ms_played": 60000,
            }).encode())
        stream.write(b"]")
        stream.seek(0)
        start = time.perf_counter()
        result = import_spotify_history(repos, "synthetic", filename="history.json", file_bytes=stream)
    print(json.dumps({
        "processed": result["processed"], "seconds": round(time.perf_counter() - start, 3),
        "sampled_peak_rss_kib_linux": max(peak_rss, rss_kib()),
        "note": "Parser/summary smoke only; no DB/network or concurrent-user capacity measurement.",
    }))


if __name__ == "__main__":
    main()
