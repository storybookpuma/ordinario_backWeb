import io
import json
import unittest
import zipfile

from src.services.spotify_import import (
    build_import_summary,
    iter_history_items,
    safe_zip_json_entries,
    signal_strength,
    spotify_track_id,
)


class SpotifyTrackIdTests(unittest.TestCase):
    def test_extracts_id_from_valid_uri(self):
        self.assertEqual(spotify_track_id("spotify:track:abc123"), "abc123")

    def test_returns_none_for_invalid_uri(self):
        self.assertIsNone(spotify_track_id("spotify:album:abc123"))
        self.assertIsNone(spotify_track_id("not-a-uri"))
        self.assertIsNone(spotify_track_id(None))
        self.assertIsNone(spotify_track_id(""))


class SignalStrengthTests(unittest.TestCase):
    def test_full_play_reaches_cap(self):
        self.assertEqual(signal_strength(240000, False), 1.0)

    def test_short_play_has_minimum(self):
        self.assertGreaterEqual(signal_strength(1000, False), 0.05)

    def test_skipped_reduces_strength(self):
        full = signal_strength(240000, False)
        skipped = signal_strength(240000, True)
        self.assertLess(skipped, full)

    def test_zero_ms_floor(self):
        self.assertGreaterEqual(signal_strength(0, False), 0.05)


class SafeZipJsonEntriesTests(unittest.TestCase):
    def _make_zip(self, files):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            for name, content in files:
                zf.writestr(name, content)
        return buf.getvalue()

    def test_yields_streaming_history_entries(self):
        data = self._make_zip([("Streaming_History_Audio_0.json", json.dumps([{"ts": "2024-01-01T00:00:00Z"}]))])
        entries = list(safe_zip_json_entries(data))
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0][0], "Streaming_History_Audio_0.json")

    def test_skips_non_streaming_history_files(self):
        data = self._make_zip([
            ("Streaming_History_Audio_0.json", json.dumps([])),
            ("Userdata.json", json.dumps({})),
        ])
        entries = list(safe_zip_json_entries(data))
        self.assertEqual(len(entries), 1)

    def test_rejects_too_many_files(self):
        files = [(f"Streaming_History_Audio_{i}.json", "[]") for i in range(50)]
        data = self._make_zip(files)
        with self.assertRaises(ValueError):
            list(safe_zip_json_entries(data))

    def test_rejects_zip_slip_absolute_path(self):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            zf.writestr("/etc/passwd.json", "[]")
        with self.assertRaises(ValueError):
            list(safe_zip_json_entries(buf.getvalue()))

    def test_rejects_zip_slip_directory_traversal(self):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            zf.writestr("../../etc/passwd.json", "[]")
        with self.assertRaises(ValueError):
            list(safe_zip_json_entries(buf.getvalue()))


class IterHistoryItemsTests(unittest.TestCase):
    def test_yields_dict_items(self):
        items = [{"a": 1}, {"b": 2}]
        result = list(iter_history_items("test.json", json.dumps(items).encode()))
        self.assertEqual(result, items)

    def test_raises_on_invalid_json(self):
        with self.assertRaises(ValueError):
            list(iter_history_items("test.json", b"not json"))

    def test_raises_on_non_list(self):
        with self.assertRaises(ValueError):
            list(iter_history_items("test.json", json.dumps({"not": "a list"}).encode()))

    def test_skips_non_dict_items(self):
        result = list(iter_history_items("test.json", json.dumps([1, "str", {"ok": True}]).encode()))
        self.assertEqual(result, [{"ok": True}])


class BuildImportSummaryTests(unittest.TestCase):
    def test_builds_summary_with_stats(self):
        from collections import Counter
        summary = build_import_summary(
            processed=100,
            skipped=5,
            total_ms=3600000,
            years=Counter({2024: 3600000}),
            tracks=Counter({("id1", "Song", "Artist"): 3600000}),
            artists=Counter({"Artist": 3600000}),
            albums=Counter({("Album", "Artist"): 3600000}),
            platforms=Counter({"android": 50}),
        )
        self.assertEqual(summary["processedPlays"], 100)
        self.assertEqual(summary["skippedRows"], 5)
        self.assertEqual(summary["totalHours"], 1.0)
        self.assertEqual(summary["topTracks"][0]["name"], "Song")
        self.assertEqual(summary["topArtists"][0]["name"], "Artist")


if __name__ == "__main__":
    unittest.main()
