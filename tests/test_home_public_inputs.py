import unittest
from unittest.mock import Mock, patch

from src.app import create_app, create_session_token
from src.blueprints.mobile import home
from src.services import home_public_data as public
from src.services.rating_effects import _invalidate_rating_caches
from src.utils.cache import TimedCache, mobile_home_cache_key


class HomePublicInputsTests(unittest.TestCase):
    def setUp(self):
        self.repos = Mock()
        self.repos.users.find_session_by_identity.side_effect = lambda uid: {"_id": uid, "following": []}
        self.repos.taste_profiles.get_for_user.return_value = {}
        self.repos.music_signals.list_for_user.return_value = []
        self.repos.music_entities.recent_by_type.return_value = []
        self.repos.music_entities.find_many.return_value = []
        self.repos.ratings.top_rated.return_value = []
        self.repos.ratings.client.rpc.side_effect = lambda _name, params: [
            {"type": "rating", "username": params["p_user_ids"][0], "entity_id": "private-activity"}
        ]
        self.cache = TimedCache()
        self.app = create_app({"TESTING": True, "IS_PRODUCTION": False, "REDIS_URL": None}, repos=self.repos, cache=self.cache)

    def get_home(self, uid):
        with self.app.app_context():
            auth = {"Authorization": f"Bearer {create_session_token(uid)}"}
        with self.app.test_client() as test_client:
            return test_client.get("/mobile/home", headers=auth)

    def test_public_overlay_enriches_only_displayed_types(self):
        self.app.config["SPOTIFY_PERSONAL_FEATURES"] = False
        self.repos.music_signals.list_for_user.return_value = [
            {"entity_type": kind, "entity_id": kind+"1", "source":"songbox", "signal_type":"rating"}
            for kind in ("song","album","artist")
        ]
        with self.app.app_context():
            payload = home._build_personal_home_overlay(self.repos, {"_id":"user"}, 1)
        self.repos.music_signals.list_for_user.assert_called_once_with("user", limit=350,source="songbox")
        self.assertEqual([c.args[0] for c in self.repos.music_entities.find_many.call_args_list], ["album","artist"])
        self.assertEqual(payload["recentlyListened"],[])

    def test_distinct_accounts_share_only_db_catalog_and_ranking_not_listening_or_activity(self):
        def live(token, *, signed_in, **_):
            if not signed_in:
                return {}
            return {"recentlyListened": [{
                "id": f"play-{token}", "entityType": "song", "name": f"Local play {token}",
                "playedAt": "2026-10-01T00:00:00Z",
            }]}
        with (
            patch.object(home, "get_valid_spotify_token", side_effect=lambda uid, _users: uid),
            patch.object(home, "fetch_spotify_home", side_effect=live),
        ):
            first, second = self.get_home("alice"), self.get_home("bob")
        self.assertEqual([first.status_code, second.status_code], [200, 200])
        for response, uid in [(first, "alice"), (second, "bob")]:
            self.assertEqual(response.json["recentlyListened"][0]["id"], f"play-{uid}")
            self.assertEqual(response.json["activity"][0]["username"], uid)
        self.repos.ratings.top_rated.assert_called_once_with("song", 10)
        self.assertEqual(self.repos.music_entities.recent_by_type.call_count, 2)
        self.assertEqual(self.repos.ratings.client.rpc.call_count, 2)

    def test_provider_resolution_cannot_mutate_shared_catalog_input(self):
        row = {"spotify_id": "local", "entity_type": "album", "name": "Album", "metadata": {"baseline": True}}
        def mutate(_repos, _entity_type, _entity_id, *, access_token, existing, timeout):
            existing["metadata"]["enriched"] = True
            return existing
        with (
            patch.object(home, "is_incomplete_entity", return_value=True),
            patch.object(home, "resolve_music_entity", side_effect=mutate),
        ):
            home._resolve_rows_for_home(self.repos, "album", [row], access_token="private", max_resolve=4)
        self.assertEqual(row["metadata"], {"baseline": True})

    def test_song_rating_invalidates_shared_projection_without_publishing_a_failed_ranking(self):
        self.repos.ratings.top_rated.side_effect = [[], TimeoutError("local fixture"), []]
        first, _ = public.get_home_public_inputs(self.repos, self.cache)
        self.assertFalse(first["ranking_unavailable"])
        _invalidate_rating_caches(self.cache, "album", "album", "alice")
        self.assertEqual(public.get_home_public_inputs(self.repos, self.cache)[0], first)
        _invalidate_rating_caches(self.cache, "song", "song", "alice")
        self.assertTrue(public.get_home_public_inputs(self.repos, self.cache)[0]["ranking_unavailable"])
        self.assertFalse(public.get_home_public_inputs(self.repos, self.cache)[0]["ranking_unavailable"])
        self.assertEqual(self.repos.ratings.top_rated.call_count, 3)

    def test_reused_snapshot_does_not_extend_private_response_age(self):
        shared = {"album": [], "artist": [], "ranking": [], "ranking_unavailable": False}
        with (
            patch.object(home, "get_home_public_inputs", return_value=(shared, 24)),
            patch.object(home, "get_valid_spotify_token", return_value=None),
            patch.object(home, "get_spotify_app_token", return_value=None),
            patch.object(home, "fetch_spotify_home", return_value={}),
            patch.object(self.cache, "set", wraps=self.cache.set) as store,
        ):
            self.assertEqual(self.get_home("alice").status_code, 200)
        stored = [call for call in store.call_args_list if call.args[0] == mobile_home_cache_key("alice")]
        self.assertEqual(stored[0].kwargs["ttl"], 15)
