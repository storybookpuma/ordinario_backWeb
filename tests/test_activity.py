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


class ActivityTests(unittest.TestCase):
    def setUp(self):
        app_module = importlib.import_module("src.app")
        self.repos = MagicMock()
        self.repos.users.find_session_by_identity.side_effect = lambda user_id: {"_id": user_id, "following": ["friend"]}
        self.app = app_module.create_app({"TESTING": True}, repos=self.repos, cache=TimedCache())
        with self.app.app_context():
            self.viewer = {"Authorization": f"Bearer {app_module.create_session_token('viewer')}"}
            self.other_viewer = {"Authorization": f"Bearer {app_module.create_session_token('other')}"}

    def test_global_cache_applies_blocks_per_viewer_and_keeps_the_cursor(self):
        timestamp = "2026-01-01T10:00:00+00:00"
        self.repos.ratings.client.rpc.return_value = [
            {"user_id": "profile-1", "type": "rating", "occurred_at": timestamp},
            {"user_id": "profile-2", "type": "comment", "occurred_at": "2026-01-01T09:00:00+00:00"},
        ]
        self.repos.users.blocked_user_ids.side_effect = [{"profile-1"}, set(), {"profile-1"}]
        client = self.app.test_client()

        self.assertEqual(client.get("/activity").status_code, 401)
        route = "/activity?scope=global&limit=1"
        hidden = client.get(route, headers=self.viewer)
        shown = client.get(route, headers=self.other_viewer)
        self.assertEqual(hidden.status_code, 200)
        self.assertEqual(shown.status_code, 200)
        self.assertEqual(hidden.json, {"activities": [], "hasMore": True, "nextCursor": timestamp})
        self.assertEqual(shown.json["activities"][0]["userId"], "profile-1")
        self.assertEqual(client.get(route, headers=self.viewer).json, hidden.json)
        self.repos.ratings.client.rpc.assert_called_once_with("activity_feed", {
            "p_user_ids": None, "p_limit": 2, "p_before": None,
        })

    def test_personalized_activity_scopes_the_query_and_cache_by_user(self):
        self.repos.ratings.client.rpc.return_value = []
        self.repos.users.blocked_user_ids.return_value = set()
        client = self.app.test_client()
        route = "/activity?scope=personalized&limit=5&cursor=older"

        response = client.get(route, headers=self.viewer)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json, {"activities": [], "hasMore": False, "nextCursor": None})
        self.repos.ratings.client.rpc.assert_called_once_with("activity_feed", {
            "p_user_ids": ["friend", "viewer"], "p_limit": 6, "p_before": "older",
        })
        self.assertEqual(client.get(route, headers=self.other_viewer).status_code, 200)
        self.assertEqual(self.repos.ratings.client.rpc.call_args.args[1]["p_user_ids"], ["friend", "other"])
