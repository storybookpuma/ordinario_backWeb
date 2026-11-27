import importlib
import unittest
from unittest.mock import MagicMock
from uuid import UUID

from src.blueprints.mobile.profile import _build_taste_wall_payload
from src.repositories.supabase.music_signals_repository import SupabaseMusicSignalsRepository
from src.utils.cache import TimedCache
from src.utils.timestamp_cursor import encode_timestamp_cursor, parse_timestamp_cursor


class TasteWallCursorTests(unittest.TestCase):
    def setUp(self):
        self.older = "2026-11-01T00:00:00Z"
        self.stamp = "2026-11-02T00:00:00+00:00"
        self.transport = MagicMock()
        self.repos = MagicMock()
        self.repos.music_signals = SupabaseMusicSignalsRepository(self.transport)
        self.repos.users.find_basic_by_identity.return_value = {"_id": "viewer"}
        app_module = importlib.import_module("src.app")
        self.app = app_module.create_app({"TESTING": True}, repos=self.repos, cache=TimedCache())
        self.client = self.app.test_client()
        with self.app.app_context():
            self.headers = {"Authorization": f"Bearer {app_module.create_session_token('viewer')}"}

    @staticmethod
    def row(index, stamp):
        return {"id": str(UUID(int=index)), "occurred_at": stamp, "entity_type": "song",
                "entity_id": f"song-{index}", "source": "songbox"}

    def test_taste_wall_uses_last_returned_row_not_lookahead_and_accepts_legacy(self):
        first = [self.row(i, self.stamp) for i in reversed(range(2, 13))]
        second = [self.row(2, self.stamp), self.row(1, self.older)]
        self.transport.select.side_effect = [first, second, [second[1]]]
        path = "/taste/wall"

        result = self.client.get(path, query_string={"limit": 10}, headers=self.headers)
        self.assertEqual(result.status_code, 200)
        token = result.json["nextCursor"]
        self.assertEqual(parse_timestamp_cursor(token), (self.stamp, first[9]["id"]))
        self.assertTrue(result.json["hasMore"])
        self.assertEqual(result.json["totalSignals"], 10)

        result = self.client.get(path, query_string={"limit": 10, "cursor": token}, headers=self.headers)
        self.assertEqual(result.status_code, 200)
        self.assertEqual([item["entityId"] for item in result.json["recentItems"]], ["song-2", "song-1"])
        self.assertIsNone(result.json["nextCursor"])
        self.assertFalse(result.json["hasMore"])
        second_query = self.transport.select.call_args.kwargs
        self.assertEqual(second_query["order"], "occurred_at.desc,id.desc")
        self.assertIn(first[9]["id"], second_query["raw_filters"]["or"])
        self.assertEqual(second_query["limit"], 11)

        result = self.client.get(path, query_string={"limit": 10, "cursor": self.stamp}, headers=self.headers)
        self.assertEqual(result.json["recentItems"][0]["entityId"], "song-1")
        self.assertEqual(self.transport.select.call_args.kwargs["raw_filters"], {"occurred_at": f"lt.{self.stamp}"})
        result = self.client.get(path, query_string={"cursor": "broken"}, headers=self.headers)
        self.assertEqual(result.status_code, 400)
        self.assertEqual(result.json["code"], "invalid_cursor")

    def test_profile_initial_taste_wall_cursor_matches_paginated_contract(self):
        first = [self.row(i, self.stamp) for i in reversed(range(1, 52))]
        self.transport.select.return_value = first
        payload = _build_taste_wall_payload(self.repos, "viewer")
        self.assertEqual(payload["nextCursor"], encode_timestamp_cursor(self.stamp, first[49]["id"]))
        self.assertTrue(payload["hasMore"])
