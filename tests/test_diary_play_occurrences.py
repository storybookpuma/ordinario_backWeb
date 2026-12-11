import unittest
from unittest.mock import Mock
from uuid import UUID

from src.blueprints.profile_journal import _encode_journal_cursor, _journal_cursor
from src.repositories.supabase.music_signals_repository import SupabaseMusicSignalsRepository


class DiaryPlayOccurrenceTests(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        self.client.select_one.return_value = None
        self.client.upsert_many.side_effect = lambda _table, payloads, **_kw: payloads
        self.repos = SupabaseMusicSignalsRepository(self.client)

    def record(self, timestamp, user_id="viewer"):
        return self.repos.upsert(
            user_id, "spotify_api", "recent_play", "song",
            entity_id="track", spotify_id="track", occurred_at=timestamp,
        )

    def test_distinct_plays_insert_independently_and_replay_has_same_uuid(self):
        first = self.record("2026-11-28T08:00:00.100Z")
        replay = self.record("2026-11-28T02:00:00.1-06:00")
        second = self.record("2026-11-28T08:00:00.101Z")
        other_user = self.record("2026-11-28T08:00:00.100Z", user_id="other")
        self.assertEqual(first["id"], replay["id"])
        self.assertNotEqual(first["id"], second["id"])
        self.assertNotEqual(first["id"], other_user["id"])
        for call in self.client.upsert_many.call_args_list:
            self.assertEqual(call.kwargs, {"on_conflict": "id", "returning": True, "ignore_duplicates": True})
        self.client.update.assert_not_called()

    def test_a_known_exact_legacy_occurrence_is_kept(self):
        legacy = {"id": "legacy"}
        self.client.select_one.return_value = legacy
        self.assertEqual(self.record("2026-11-28T08:00:00Z"), legacy)
        self.assertEqual(self.client.select_one.call_args.kwargs["occurred_at"], "2026-11-28T08:00:00+00:00")
        self.client.upsert_many.assert_not_called()

    def test_missing_or_naive_timestamp_does_not_manufacture_listening_history(self):
        for stamp in (None, "unparseable", "2026-11-28T08:00:00"):
            self.assertIsNone(self.record(stamp))
        self.client.select_one.assert_not_called()
        self.client.upsert_many.assert_not_called()

    def test_journal_accepts_preexisting_cursor_and_distinguishes_tied_kinds(self):
        ts = "2026-11-28T08:00:00+00:00"
        row = {"occurred_at": ts, "id": str(UUID(int=7)), "event_kind": 3}
        self.assertEqual(_journal_cursor(_encode_journal_cursor(row)), (ts, row["id"], 3))
        self.assertEqual(_journal_cursor(_encode_journal_cursor({**row, "event_kind": 2})), (ts, row["id"], 2))
        self.assertEqual(_journal_cursor(f"v2:{ts}|{row['id']}"), (ts, row["id"], 0))
        with self.assertRaises(ValueError):
            _journal_cursor(f"v3:{ts}|{row['id']}|4")
