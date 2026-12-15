import unittest
from datetime import datetime, timedelta, timezone

from src.spotify_integration import next_spotify_sync_at
from src.utils.dates import parse_datetime


class DateParsingTests(unittest.TestCase):
    def test_naive_dates_default_to_utc_and_explicit_offsets_survive(self):
        stamp = datetime(2026, 1, 31, 22)
        for value in (stamp, stamp.isoformat(), stamp.isoformat() + "Z"):
            with self.subTest(value=value):
                self.assertEqual(parse_datetime(value), stamp.replace(tzinfo=timezone.utc))
        offset = timezone(timedelta(hours=-6))
        aware = stamp.replace(tzinfo=offset)
        self.assertEqual(parse_datetime(aware.isoformat()).tzinfo, offset)
        self.assertEqual(next_spotify_sync_at({"last_spotify_sync_at": aware}), aware + timedelta(days=1))

    def test_invalid_or_missing_sync_dates_have_no_deadline(self):
        for value in (None, "", "invalid"):
            self.assertIsNone(next_spotify_sync_at({"last_spotify_sync_at": value}))
