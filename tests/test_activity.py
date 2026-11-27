import importlib
import os
import unittest
from unittest.mock import MagicMock

from src.utils.cache import TimedCache

os.environ.setdefault("JWT_SECRET_KEY", "test-jwt-secret")
os.environ.setdefault("SECRET_KEY", "test-secret")
os.environ.setdefault("SUPABASE_URL", "https://example.supabase.co")
os.environ.setdefault("SUPABASE_SERVICE_ROLE_KEY", "test-service-role-key")
os.environ.setdefault("CREATE_DB_INDEXES", "false")

TIMESTAMP = "2026-01-01T10:00:00+00:00"
A = "10000000-0000-0000-0000-000000000001"
B = "10000000-0000-0000-0000-000000000002"
C = "10000000-0000-0000-0000-000000000003"


def event(user, event_type, kind, event_id):
    return {"user_id": user, "type": event_type, "event_kind": kind, "event_id": event_id, "occurred_at": TIMESTAMP}


class ActivityTests(unittest.TestCase):
    def setUp(self):
        app_module = importlib.import_module("src.app")
        self.repos = MagicMock()
        self.repos.users.find_session_by_identity.side_effect = lambda user_id: {"_id": user_id, "following": ["friend"]}
        self.repos.users.blocked_user_ids.return_value = set()
        self.app = app_module.create_app({"TESTING": True}, repos=self.repos, cache=TimedCache())
        with self.app.app_context():
            self.viewer = {"Authorization": f"Bearer {app_module.create_session_token('viewer')}"}
            self.other_viewer = {"Authorization": f"Bearer {app_module.create_session_token('other')}"}

    def test_global_cache_does_not_mix_block_sets_and_forwards_filter_to_rpc(self):
        rows = [event("profile-1", "comment", 3, A), event("profile-2", "rating", 2, B), event("profile-3", "favorite", 1, C)]
        self.repos.ratings.client.rpc.side_effect = lambda name, params: [
            row for row in rows if row["user_id"] not in params["p_excluded_user_ids"]
        ][:params["p_limit"]]
        self.repos.users.blocked_user_ids.side_effect = [{"profile-1"}, set(), {"profile-1"}, {"profile-1", "profile-2"}]
        client = self.app.test_client()

        self.assertEqual(client.get("/activity").status_code, 401)
        route = "/activity?scope=global&limit=1"
        hidden = client.get(route, headers=self.viewer)
        shown = client.get(route, headers=self.other_viewer)
        self.assertEqual(hidden.status_code, 200)
        self.assertEqual(shown.status_code, 200)
        self.assertEqual(hidden.json["activities"][0]["activityId"], f"rating:{B}")
        self.assertEqual(hidden.json["nextCursor"], f"v2:{TIMESTAMP}|2|{B}")
        self.assertTrue(hidden.json["hasMore"])
        self.assertEqual(shown.json["activities"][0]["activityId"], f"comment:{A}")
        self.assertEqual(client.get(route, headers=self.viewer).json, hidden.json)
        updated = client.get(route, headers=self.viewer).json
        self.assertEqual(updated["activities"][0]["activityId"], f"favorite:{C}")
        self.assertFalse(updated["hasMore"])
        self.assertEqual(self.repos.ratings.client.rpc.call_count, 3)
        self.assertEqual(self.repos.ratings.client.rpc.call_args_list[0].args, ("activity_feed_page", {
            "p_user_ids": None, "p_excluded_user_ids": ["profile-1"], "p_limit": 2,
            "p_before": None, "p_before_kind": None, "p_before_id": None,
        }))

    def test_legacy_cursor_and_personalized_scope(self):
        self.repos.ratings.client.rpc.return_value = []
        client = self.app.test_client()
        params = {"scope": "personalized", "limit": 5, "cursor": "2026-01-01T04:00:00-06:00"}

        response = client.get("/activity", query_string=params, headers=self.viewer)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json, {"activities": [], "hasMore": False, "nextCursor": None})
        self.repos.ratings.client.rpc.assert_called_once_with("activity_feed_page", {
            "p_user_ids": ["friend", "viewer"], "p_excluded_user_ids": [], "p_limit": 6,
            "p_before": TIMESTAMP, "p_before_kind": None, "p_before_id": None,
        })
        self.assertEqual(client.get("/activity", query_string=params, headers=self.other_viewer).status_code, 200)
        self.assertEqual(self.repos.ratings.client.rpc.call_args.args[1]["p_user_ids"], ["friend", "other"])

    def test_compound_cursor_and_validation(self):
        self.repos.ratings.client.rpc.return_value = [event("profile-3", "favorite", 1, C)]
        client = self.app.test_client()
        response = client.get("/activity", query_string={"cursor": f"v2:{TIMESTAMP}|2|{B}"}, headers=self.viewer)
        self.assertEqual(response.status_code, 200)
        self.assertIsNone(response.json["nextCursor"])
        params = self.repos.ratings.client.rpc.call_args.args[1]
        self.assertEqual((params["p_before"], params["p_before_kind"], params["p_before_id"]), (TIMESTAMP, 2, B))
        for invalid in ("yesterday", f"v2:{TIMESTAMP}|99|{A}", "v2:not-a-cursor", "2026-01-01T10:00:00"):
            with self.subTest(invalid=invalid):
                response = client.get("/activity", query_string={"cursor": invalid}, headers=self.viewer)
                self.assertEqual(response.status_code, 400)
                self.assertEqual(response.json["code"], "invalid_cursor")
        self.assertEqual(self.repos.ratings.client.rpc.call_count, 1)
