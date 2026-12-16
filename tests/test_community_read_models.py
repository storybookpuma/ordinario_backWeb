import importlib
import unittest
from unittest.mock import MagicMock, patch

from src.repositories.supabase.ratings_repository import SupabaseRatingsRepository
from src.utils.cache import TimedCache


class CommunityReadModelTests(unittest.TestCase):
    def setUp(self):
        self.module = importlib.import_module("src.app")
        self.repos = MagicMock()
        self.cache = TimedCache()
        app = self.module.create_app({"TESTING": True}, repos=self.repos, cache=self.cache)
        self.client = app.test_client()
        with app.app_context():
            self.headers = {"Authorization": "Bearer " + self.module.create_session_token("viewer")}

    def test_rank_failure_is_retryable_and_never_looks_like_empty(self):
        self.repos.ratings.top_rated.side_effect = [RuntimeError("ranking source unavailable"), []]
        path = "/charts/top_rated?entityType=song&limit=7"
        failed = self.client.get(path, headers=self.headers)
        self.assertEqual(failed.status_code, 503)
        self.assertEqual(failed.json["code"], "ranking_unavailable")
        empty = self.client.get(path, headers=self.headers)
        self.assertEqual(empty.status_code, 200)
        self.assertEqual(empty.json, {"entityType": "song", "items": []})
        self.assertEqual(self.repos.ratings.top_rated.call_count, 2)

    def test_rank_is_catalog_enriched_in_one_batch_and_never_uses_user_spotify(self):
        self.repos.ratings.top_rated.return_value = [
            {"_id": "b", "averageRating": 9.88, "ratingCount": 2, "name": "rating name"},
            {"_id": "a", "averageRating": 8, "ratingCount": 1, "name": "rating fallback"},
        ]
        self.repos.music_entities.find_many.return_value = [
            {"spotify_id": "b", "name": "canonical name", "image": "https://example.invalid/image", "artist": "example"},
        ]
        with patch.object(self.module, "get_valid_spotify_token") as spotify:
            r = self.client.get("/charts/top_rated?entityType=song", headers=self.headers)
            spotify.assert_not_called()
        self.assertEqual(r.status_code, 200)
        self.assertEqual([(c["entityId"], c["name"], c["averageRating"]) for c in r.json["items"]],
                         [("b", "canonical name", 9.88), ("a", "rating fallback", 8)])
        self.assertNotIn("entityType", r.json["items"][0])
        self.repos.music_entities.find_many.assert_called_once_with("song", ["b", "a"])

    def test_ranking_filters_cache_and_mapping(self):
        fixture = {"items": [{"entityId": "album-1", "name": "Local", "averageRating": 8,
                              "ratingCount": 7, "reviewCount": 3, "image": "https://example.invalid/1"}],
                   "genres": ["Indie"], "decades": [1990]}
        rpc = MagicMock()
        rpc.rpc.return_value = fixture
        self.repos.ratings = SupabaseRatingsRepository(rpc)
        path = "/charts/top_rated?entityType=album&sort=reviews&days=30&minVotes=5&genre=Indie&decade=1990"
        with patch.object(self.module, "get_valid_spotify_token") as token:
            for _ in range(2):
                result = self.client.get(path, headers=self.headers)
                self.assertEqual(result.status_code, 200)
                self.assertEqual(result.json["items"], fixture["items"])
                self.assertEqual(result.json["ranking"]["genres"], ["Indie"])
                self.assertEqual(result.json["ranking"]["filters"]["days"], 30)
            rpc.rpc.assert_called_once_with("songbox_community_chart", {
                "p_entity_type": "album", "p_limit": 20, "p_sort": "reviews", "p_days": 30,
                "p_votes": 5, "p_genre": "Indie", "p_decade": 1990,
            })
            self.client.get(path.replace("days=30", "days=7"), headers=self.headers)
            self.assertEqual(rpc.rpc.call_count, 2)
            token.assert_not_called()

    def test_chart_rejects_unsupported_filters_and_retries_invalid_pages(self):
        url = "/charts/top_rated?entityType=artist&"
        for query in ["sort=spotify", "days=abc", "days=-1", "decade=1993", "minVotes=4", "genre="+"a"*41]:
            self.assertEqual(self.client.get(url + query, headers=self.headers).status_code, 400)
        chart = self.repos.ratings.community_chart
        chart.assert_not_called()
        chart.side_effect = [None, {"items": [], "genres": [], "decades": []}]
        self.assertEqual(self.client.get(url + "sort=weighted", headers=self.headers).status_code, 503)
        self.assertEqual(self.client.get(url + "sort=weighted", headers=self.headers).status_code, 200)

    def test_profile_totals_come_from_storage_not_the_preview_or_session(self):
        profile = {"_id": "viewer", "username": "example", "following": ["sample"]}
        self.repos.users.find_session_by_identity.return_value = profile
        self.repos.users.find_by_id.return_value = profile
        self.repos.users.find_by_username.return_value = profile
        self.repos.users.social_counts_for.return_value = {"followers": 430, "following": 1500}
        self.repos.favorites.list_with_total.side_effect = lambda user, limit=None: ([
            {"entityId": str(i)} for i in range(25)
        ][:limit], 1030)
        self.repos.favorites.count_for_user.return_value = 1030
        self.repos.users.find_many_by_ids.return_value = []
        self.repos.music_signals.recent_for_user_cursor.return_value = []
        expected = {"followers": 430, "following": 1500, "favorites": 1030}
        public = self.client.get("/public_profile/example")
        self.repos.favorites.list_with_total.assert_called_once_with(profile, limit=24)
        details = self.client.get("/profile_details?profile_id=viewer", headers=self.headers)
        own = self.client.get("/mobile/profile/me", headers=self.headers)
        self.assertEqual((public.status_code, details.status_code, own.status_code), (200, 200, 200))
        self.assertEqual((public.json["counts"], details.json["counts"], own.json["stats"]), (expected,) * 3)
        self.assertEqual(len(public.json["favorites"]), 24)
        self.repos.favorites.count_for_user.assert_not_called()

    def test_computed_similarity_persists_the_same_top_order(self):
        def favorite(n):
            return {"entityType": "song", "entityId": str(n)}

        self.repos.users.find_session_by_identity.return_value = {"_id": "viewer", "following": []}
        self.repos.users.blocked_user_ids.return_value = set()
        self.repos.users.similarity_suggestions.return_value = []
        self.repos.favorites.list_for_user.return_value = [favorite(1)]
        discovered = [{"_id": f"p{i}", "username": f"test{i}"} for i in range(55)]
        self.repos.users.discover_profiles.return_value = discovered
        self.repos.favorites.list_for_users.return_value = {"p54": [favorite(1)]}
        r = self.client.get("/social/suggestions?limit=2", headers=self.headers)
        self.assertEqual(r.status_code, 200)
        shown = [item["id"] for item in r.json["suggestions"]]
        self.assertEqual(shown, ["p54", "p0"])
        persisted = self.repos.users.upsert_similarity_edges.call_args.args[1]
        self.assertEqual([edge["neighbor_id"] for edge in persisted[:2]], shown)
        self.assertEqual(len(persisted), 50)


class RankRepositoryTests(unittest.TestCase):
    def test_cannot_fall_back_to_a_partial_list_of_votes(self):
        client = MagicMock()
        client.rpc.side_effect = RuntimeError("offline")
        with self.assertRaisesRegex(RuntimeError, "offline"):
            SupabaseRatingsRepository(client).top_rated("song")
        client.select.assert_not_called()
