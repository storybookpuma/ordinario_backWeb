import importlib
import unittest
from unittest.mock import MagicMock, patch

from redis.exceptions import RedisError

from src.utils.cache import TimedCache, entity_state_cache_key, mobile_entity_public_cache_key


class RatingCacheScopeTests(unittest.TestCase):
    def setUp(self):
        app_module = importlib.import_module("src.app")
        self.cache = TimedCache()
        self.repos = MagicMock()
        self.ratings = {}
        self.repos.users.find_basic_by_identity.side_effect = lambda uid: {"_id": uid}
        self.repos.ratings.find_user_rating.side_effect = (
            lambda kind, item, actor: {"rating": self.ratings[kind, item, actor]}
            if (kind, item, actor) in self.ratings else None
        )
        self.repos.ratings.create.side_effect = self._write
        self.repos.ratings.update_rating.side_effect = self._write
        self.repos.ratings.delete_rating.side_effect = lambda kind, item, actor: self.ratings.pop((kind, item, actor))
        self.repos.ratings.summarize_entity.side_effect = self._summary
        self.repos.favorites.exists.return_value = False
        self.repos.comments.count_for_entity.return_value = 0
        self.app = app_module.create_app(
            {"TESTING": True, "REDIS_URL": None}, repos=self.repos, cache=self.cache,
        )
        self.client = self.app.test_client()
        with self.app.app_context():
            self.alice = {"Authorization": f"Bearer {app_module.create_session_token('alice')}"}
            self.bob = {"Authorization": f"Bearer {app_module.create_session_token('bob')}"}

    def _write(self, kind, item, actor, rating, **_kwargs):
        self.ratings[kind, item, actor] = rating

    def _summary(self, kind, item):
        ratings = [rating for (k, i, _actor), rating in self.ratings.items() if (k, i) == (kind, item)]
        return {
            "ratingCount": len(ratings),
            "averageRating": sum(ratings) / len(ratings) if ratings else 0,
            "ratingDistribution": {str(i): ratings.count(i) for i in range(1, 11)},
        }

    def _detail(self, item, headers=None):
        response = self.client.get(f"/mobile/entity/song/{item}", headers=headers or self.alice)
        self.assertEqual(response.status_code, 200, response.json)
        return response.json["song"]

    def test_target_rebuilds_after_create_edit_delete_without_refetching_unrelated_warm_entity(self):
        target_public = mobile_entity_public_cache_key("song", "target")
        target_private = entity_state_cache_key("alice", "song", "target")
        others_private = entity_state_cache_key("bob", "song", "target")
        unaffected = mobile_entity_public_cache_key("song", "other")
        unaffected_same_id_diff_type = mobile_entity_public_cache_key("album", "target")
        song_chart = "charts:top_rated:v2:song:20"
        album_chart = "charts:top_rated:v2:album:20"
        activity = "activity:v3:fixture"

        with (
            patch("src.blueprints.mobile.entities.resolve_music_entity", return_value={"name": "From local", "artist": "Fixture Artist", "image": "cover"}) as resolve,
            patch("src.blueprints.mobile.entities.get_valid_spotify_token", return_value=None),
            patch("src.blueprints.mobile.entities.get_spotify_app_token", return_value=None),
        ):
            self.assertEqual(self._detail("target")["ratingCount"], 0)
            self.assertEqual(self._detail("target", self.bob)["userRating"], 0)
            self._detail("other")
            self.cache.set(unaffected_same_id_diff_type, {"album": True})
            self.cache.set(album_chart, "keep")
            for method, rating, status in (("POST", 9, 201), ("PUT", 4, 200), ("DELETE", 0, 200)):
                self.cache.set(song_chart, "stale")
                self.cache.set(activity, "stale")
                before = resolve.call_count
                response = self.client.open(
                    "/rate_entity", method=method, headers=self.alice,
                    json={"entityType": "song", "entityId": "target", "rating": rating},
                )
                self.assertEqual(response.status_code, status, response.json)
                self.assertIsNone(self.cache.get(target_public))
                self.assertIsNone(self.cache.get(target_private))
                self.assertIsNotNone(self.cache.get(others_private))
                self.assertIsNotNone(self.cache.get(unaffected))
                self.assertEqual(self.cache.get(unaffected_same_id_diff_type), {"album": True})
                self.assertIsNone(self.cache.get(song_chart))
                self.assertEqual(self.cache.get(album_chart), "keep")
                self.assertIsNone(self.cache.get(activity))

                self._detail("other")
                self.assertEqual(resolve.call_count, before, "unrelated cache must not rebuild")
                viewer = self._detail("target")
                self.assertEqual((viewer["userRating"], viewer["averageRating"], viewer["ratingCount"]),
                                 (rating, rating, bool(rating)))
                self.assertEqual(resolve.call_count, before + 1)
                other_viewer = self._detail("target", self.bob)
                self.assertEqual((other_viewer["userRating"], other_viewer["averageRating"]), (0, rating))
                self.assertEqual(resolve.call_count, before + 1, "same public payload is shared safely")

    def test_cold_target_and_one_transient_cache_delete_do_not_fail_durable_rating(self):
        target_public = mobile_entity_public_cache_key("song", "cold")
        actor = entity_state_cache_key("alice", "song", "cold")
        self.cache.set(actor, {"userRating": 0})
        self.cache.set("activity:v3:fixture", "stale")
        original = self.cache.delete

        def fail_once(key):
            if key == target_public:
                raise RedisError("synthetic")
            return original(key)

        with patch.object(self.cache, "delete", side_effect=fail_once):
            response = self.client.post(
                "/rate_entity", headers=self.alice, json={"entityType": "song", "entityId": "cold", "rating": 7},
            )
        self.assertEqual(response.status_code, 201)
        self.assertEqual(response.json["averageRating"], 7)
        self.assertEqual(self.ratings["song", "cold", "alice"], 7)
        self.assertIsNone(self.cache.get(actor))
        self.assertIsNone(self.cache.get("activity:v3:fixture"))
