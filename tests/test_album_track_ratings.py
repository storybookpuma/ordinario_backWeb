import unittest
from unittest.mock import MagicMock

from flask_jwt_extended import create_access_token

from src.repositories.supabase.ratings_repository import SupabaseRatingsRepository
from src.utils.cache import TimedCache, mobile_entity_public_cache_key


class AlbumTrackRatingsTests(unittest.TestCase):
    def test_bounded_queries_only_for_requested_user_and_songs(self):
        client = MagicMock()
        repo = SupabaseRatingsRepository(client)
        self.assertEqual(repo.song_ratings_for_user([], "u"), {})
        client.select.side_effect = [[{"entity_id": "s1", "rating": 9}], [{"entity_id": "s75", "rating": 6}]]
        ids = [f"s{i}" for i in range(76)]
        self.assertEqual(repo.song_ratings_for_user(ids + ["s1", None], "u"), {"s1": 9, "s75": 6})
        self.assertEqual(client.select.call_count, 2)
        for call, batch in zip(client.select.call_args_list, [ids[:75], ids[75:]], strict=True):
            self.assertEqual(call.kwargs, dict(columns="entity_id,rating", user_id="u",
                                               entity_type="song", entity_id_in=",".join(batch)))

    def test_private_ratings_never_enter_public_album(self):
        from src.app import create_app
        repos, cache = MagicMock(), TimedCache()
        app = create_app({"TESTING": True, "REDIS_URL": None}, repos=repos, cache=cache)
        repos.users.find_basic_by_identity.side_effect = lambda identity: {"_id": identity}
        repos.ratings.find_user_rating.return_value = {"rating": 4}
        repos.favorites.exists.return_value = False
        repos.ratings.song_ratings_for_user.side_effect = [{"s": 9}, {}, RuntimeError()]
        key = mobile_entity_public_cache_key("album", "a", "MX", cache=cache)
        cache.set(key, {"album": {"id": "a", "tracks": [{"id": "s"}]}}, ttl=60)
        with app.app_context():
            for user, expected in [("one", {"s": 9}), ("two", {}), ("three", None)]:
                headers = {"Authorization": "Bearer " + create_access_token(identity=user), "X-Catalog-Market": "MX"}
                response = app.test_client().get("/mobile/entity/album/a", headers=headers)
                self.assertEqual(response.status_code, 200, response.json)
                self.assertEqual(response.json["album"]["trackRatings"], expected)
                self.assertEqual(response.json["album"]["userRating"], 4)
                repos.ratings.song_ratings_for_user.assert_called_with(["s"], user)
                self.assertNotIn("trackRatings", cache.get(key)["album"])
