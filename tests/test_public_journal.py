import importlib
import unittest
from unittest.mock import MagicMock

from src.repositories.supabase.profile_journal_repository import SupabaseProfileJournalRepository
from src.utils.cache import TimedCache


class PublicJournalTests(unittest.TestCase):
    def test_public_first_and_play_pages_use_own_only_rpc(self):
        mod = importlib.import_module("src.app")
        repos = MagicMock()
        repos.users.find_basic_by_identity.return_value = {"_id": "local-viewer"}
        db = MagicMock()
        db.rpc.return_value = []
        repos.profile_journal = SupabaseProfileJournalRepository(db)
        app = mod.create_app({"TESTING": True, "SPOTIFY_PERSONAL_FEATURES": "false", "REDIS_URL": None},
                             repos=repos, cache=TimedCache())
        c = app.test_client()
        with app.app_context():
            headers = {"Authorization": "Bearer " + mod.create_session_token("local-viewer")}
        for kind in ("all", "play"):
            response = c.get("/profile/journal", query_string={"kind": kind, "limit": 2}, headers=headers)
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json, {"items": [], "nextCursor": None, "hasMore": False})
            self.assertEqual(db.rpc.call_args.args[0], "profile_own_music_journal_page")
            self.assertEqual(db.rpc.call_args.args[1]["p_kind"], kind)
            self.assertEqual(db.rpc.call_args.args[1]["p_limit"], 3)
