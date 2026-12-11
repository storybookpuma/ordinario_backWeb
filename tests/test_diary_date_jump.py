import importlib
import unittest
from unittest.mock import MagicMock
from uuid import UUID

from src.repositories.supabase.profile_journal_repository import SupabaseProfileJournalRepository
from src.utils.cache import TimedCache


class DiaryDateJumpTests(unittest.TestCase):
    def setUp(self):
        app_module = importlib.import_module("src.app")
        self.db = MagicMock()
        self.repos = MagicMock()
        self.repos.users.find_basic_by_identity.side_effect = lambda user_id: {"_id": user_id}
        self.repos.profile_journal = SupabaseProfileJournalRepository(self.db)
        app = app_module.create_app({"TESTING": True}, repos=self.repos, cache=TimedCache())
        self.client = app.test_client()
        self.path = "/profile/journal"
        with app.app_context():
            self.headers = {"Authorization": f"Bearer {app_module.create_session_token('viewer')}"}

    @staticmethod
    def _row(index, timestamp):
        return {
            "id": str(UUID(int=index)), "kind": "play", "event_kind": 1, "occurred_at": timestamp,
            "entity_type": "song", "entity_id": "track", "name": "Track", "image": None,
            "artist": None, "rating": None, "review_text": None, "source": "spotify_api",
        }

    def test_first_page_uses_exclusive_utc_bound_and_later_page_uses_returned_cursor(self):
        first = self._row(5, "2026-11-23T05:59:59.999999+00:00")
        second = self._row(4, "2026-11-22T23:59:00+00:00")
        self.db.rpc.side_effect = [[first, second], [second]]
        response = self.client.get(self.path, query_string={
            "kind": "play", "before": "2026-11-23T00:00:00-06:00", "limit": 1,
        }, headers=self.headers)
        self.assertEqual(response.status_code, 200, response.json)
        self.assertEqual(response.json["items"][0]["id"], first["id"])
        self.assertEqual(response.json["appliedBefore"], "2026-11-23T06:00:00+00:00")
        self.db.rpc.assert_called_once_with("profile_music_journal_page", {
            "p_user_id": "viewer", "p_kind": "play", "p_limit": 2,
            "p_before_time": "2026-11-23T06:00:00+00:00", "p_before_id": str(UUID(int=0)),
            "p_before_kind": 0, "p_review_id": None,
        })
        token = response.json["nextCursor"]
        self.assertTrue(token.startswith("v3:"))
        response = self.client.get(self.path, query_string={"kind": "play", "limit": 1, "cursor": token}, headers=self.headers)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json["items"][0]["id"], second["id"])
        self.assertFalse(response.json["hasMore"])
        self.assertNotIn("appliedBefore", response.json)
        self.assertEqual(self.db.rpc.call_args.args[1]["p_before_time"], first["occurred_at"])
        self.assertEqual(self.db.rpc.call_args.args[1]["p_before_id"], first["id"])
        self.assertEqual(self.db.rpc.call_args.args[1]["p_before_kind"], 1)

    def test_fractional_and_empty_result_and_no_params(self):
        self.db.rpc.return_value = []
        for query, instant in (
            ({"before": "2026-11-27t18:00:00.1234561z"}, "2026-11-27T18:00:00.123457+00:00"),
            ({"before": "2026-11-28T00:00:00.9999999+06:00"}, "2026-11-27T18:00:01+00:00"),
            ({}, None),
        ):
            result = self.client.get(self.path, query_string=query, headers=self.headers)
            self.assertEqual(result.status_code, 200)
            expected = {"items": [], "nextCursor": None, "hasMore": False}
            if instant is not None:
                expected["appliedBefore"] = instant
            self.assertEqual(result.json, expected)
            self.assertEqual(self.db.rpc.call_args.args[1]["p_before_time"], instant)

    def test_malformed_and_conflicting_params_fail_without_querying(self):
        for before in ("", "2026-11-28", "2026-11-28T01:00:00", "2026-11-28 01:00:00Z",
                       "2026-13-28T01:00:00Z", "2026-11-28T01:00:00+07:60"):
            result = self.client.get(self.path, query_string={"before": before}, headers=self.headers)
            self.assertEqual(result.status_code, 400, result.json)
            self.assertEqual(result.json["code"], "invalid_before")
        result = self.client.get(self.path, query_string={"before": "2026-11-28T01:00:00Z", "cursor": ""}, headers=self.headers)
        self.assertEqual(result.status_code, 400)
        self.assertEqual(result.json["code"], "conflicting_pagination")
        self.db.rpc.assert_not_called()
