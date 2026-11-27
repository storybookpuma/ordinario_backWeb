import importlib
import os
import time
import unittest

import requests
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

os.environ.setdefault("JWT_SECRET_KEY", "test-jwt-secret")
os.environ.setdefault("SECRET_KEY", "test-secret")
os.environ.setdefault("SUPABASE_URL", "https://example.supabase.co")
os.environ.setdefault("SUPABASE_SERVICE_ROLE_KEY", "test-service-role-key")
os.environ.setdefault("CREATE_DB_INDEXES", "false")


class IdentityUsers:
    user = {"_id": "user-1", "id": "user-1", "email": "me@example.com", "username": "Me"}

    def find_basic_by_identity(self, identity):
        return self.user if identity in ("user-1", "me@example.com") else None

    def find_by_identity(self, identity):
        return self.find_basic_by_identity(identity)

    def find_by_id(self, user_id):
        return {"_id": "user-2", "id": "user-2", "username": "Other"} if user_id == "user-2" else None

    def find_many_by_ids(self, ids):
        return []

    def add_to_set_by_id(self, *_args):
        return None


class IdentityFlowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app_module = importlib.import_module("src.app")

    def setUp(self):
        from src.utils.cache import TimedCache

        self.users = IdentityUsers()
        self.favorites = MagicMock()
        self.favorites.exists.return_value = False
        self.favorites.types_for_id.return_value = ["song"]
        self.favorites.list_for_user.return_value = []
        self.ratings = MagicMock()
        self.ratings.find_user_rating.return_value = {"rating": 8}
        self.reviews = MagicMock()
        self.reviews.list_for_user.return_value = []
        self.repos = SimpleNamespace(
            users=self.users, favorites=self.favorites, ratings=self.ratings,
            reviews=self.reviews, notifications=MagicMock(), music_signals=MagicMock(),
        )
        self.app = self.app_module.create_app({"TESTING": True}, repos=self.repos, cache=TimedCache())
        self.client = self.app.test_client()

    def headers(self, identity):
        with self.app.app_context():
            token = self.app_module.create_access_token(identity=identity)
        return {"Authorization": f"Bearer {token}"}

    def test_old_and_new_tokens_support_social_ratings_favorites_and_reviews(self):
        for identity in ("me@example.com", "user-1"):
            with self.subTest(identity=identity):
                headers = self.headers(identity)
                self.assertEqual(self.client.post("/get_following_details", json={"ids": []}, headers=headers).status_code, 200)
                self.assertEqual(self.client.get("/get_user_rating?entityType=song&entityId=track", headers=headers).status_code, 200)
                self.assertEqual(self.client.get("/get_favorites", headers=headers).status_code, 200)
                self.assertEqual(self.client.get("/profile/reviews", headers=headers).status_code, 200)
                self.assertEqual(self.client.post("/follow_user", json={"profile_id": "user-2"}, headers=headers).status_code, 200)

    def test_favorites_write_using_user_id_for_new_token(self):
        headers = self.headers("user-1")
        response = self.client.post("/add_favorite", json={"entityType": "song", "entityId": "track"}, headers=headers)
        self.assertEqual(response.status_code, 200)
        self.favorites.add_for_user.assert_called_once()
        self.assertEqual(self.favorites.add_for_user.call_args.args[0], "user-1")
        response = self.client.post("/remove_favorite", json={"entityId": "track"}, headers=headers)
        self.assertEqual(response.status_code, 200)
        self.favorites.remove_for_user.assert_called_once_with("user-1", "song", "track")

    def test_adding_the_same_favorite_twice_only_records_one_signal(self):
        self.favorites.add_for_user.side_effect = [True, False]
        payload = {"entityType": "song", "entityId": "track"}
        headers = self.headers("user-1")
        first = self.client.post("/add_favorite", json=payload, headers=headers)
        second = self.client.post("/add_favorite", json=payload, headers=headers)
        self.assertEqual((first.status_code, second.status_code), (200, 200))
        self.assertTrue(first.json["isFavorite"])
        self.assertTrue(second.json["isFavorite"])
        self.repos.music_signals.create.assert_called_once()

    def test_ambiguous_legacy_removal_requires_the_entity_type(self):
        self.favorites.types_for_id.return_value = ["song", "album"]
        headers = self.headers("user-1")
        response = self.client.post("/remove_favorite", json={"entityId": "shared"}, headers=headers)
        self.assertEqual(response.status_code, 409)
        self.favorites.remove_for_user.assert_not_called()

        payload = {"entityType": "album", "entityId": "shared"}
        response = self.client.post("/remove_favorite", json=payload, headers=headers)
        self.assertEqual(response.status_code, 200)
        self.assertFalse(response.json["isFavorite"])
        self.favorites.remove_for_user.assert_called_once_with("user-1", "album", "shared")

    def test_favorite_write_survives_cache_invalidation_failure(self):
        from redis.exceptions import ConnectionError as RedisConnectionError

        with patch.object(self.app.extensions["cache"], "delete", side_effect=RedisConnectionError("Redis down")):
            response = self.client.post(
                "/add_favorite", json={"entityType": "song", "entityId": "track"}, headers=self.headers("user-1"),
            )
        self.assertEqual(response.status_code, 200)
        self.favorites.add_for_user.assert_called_once()

    def test_spotify_token_refresh_uses_real_email_and_updates_by_id(self):
        from src import spotify_integration

        self.users.user.update({
            "spotify_access_token": "expired", "spotify_refresh_token": "refresh",
            "spotify_token_expires_at": int(time.time()) - 1,
        })
        oauth = MagicMock()
        oauth.refresh_access_token.return_value = {"access_token": "new", "expires_at": int(time.time()) + 3600}
        self.users.update_by_id = MagicMock()
        with self.app.app_context(), patch.object(spotify_integration, "decrypt_token", side_effect=lambda _, value: value), \
                patch.object(spotify_integration, "encrypt_token", side_effect=lambda _, value: value), \
                patch.object(spotify_integration, "create_spotify_oauth", return_value=oauth) as create_oauth:
            result = spotify_integration.get_valid_spotify_token("user-1", self.users)
        self.assertEqual(result, "new")
        create_oauth.assert_called_once_with("me@example.com")
        self.users.update_by_id.assert_called_once()
        self.assertEqual(self.users.update_by_id.call_args.args[0], "user-1")
        self.assertEqual(self.users.update_by_id.call_args.args[1]["spotify_refresh_token"], "refresh")

    def test_spotify_sync_uses_user_id_for_token_lookup(self):
        from src.blueprints import spotify_data

        with self.app.app_context(), patch.object(spotify_data, "get_valid_spotify_token", return_value=None) as token:
            with self.assertRaises(PermissionError):
                spotify_data.perform_spotify_sync(self.repos, "user-1")
        token.assert_called_once_with("user-1", self.users)

    def test_missing_spotify_token_does_not_invalidate_songbox_session(self):
        from src.blueprints import spotify_data

        headers = self.headers("user-1")
        with patch.object(self.app_module, "get_valid_spotify_token", return_value=None):
            response = self.client.get("/spotify/currently_playing", headers=headers)
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.json["requires_reconnect"])
        self.assertIsNone(response.json["item"])
        self.assertEqual(self.client.get("/spotify/currently_playing").status_code, 401)

        with patch.object(spotify_data, "get_valid_spotify_token", return_value=None):
            response = self.client.post("/spotify/sync", headers=headers)
        self.assertEqual(response.status_code, 409)
        self.assertEqual(response.json["code"], "spotify_reconnect_required")

    def test_registration_handles_unique_conflict_from_database(self):
        response = requests.Response()
        response.status_code = 409
        response._content = b'{"code": "23505"}'
        users = MagicMock()
        users.find_by_email.return_value = None
        users.create.side_effect = requests.HTTPError(response=response)

        with patch.object(self.repos, "users", users):
            result = self.client.post("/register", json={
                "username": "ExistingName", "email": "new@example.com", "password": "strong-password",
            })
        self.assertEqual(result.status_code, 409)
        self.assertEqual(result.json["code"], "account_exists")

    def test_saving_existing_username_is_idempotent(self):
        users = MagicMock()
        users.find_by_identity.return_value = self.users.user
        with patch.object(self.repos, "users", users):
            response = self.client.post("/update_username", json={"username": "Me"}, headers=self.headers("user-1"))
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json["username"], "Me")
        users.update_by_id.assert_not_called()

    def test_notification_counts_and_updates_only_unread_rows(self):
        from src.repositories.supabase.notifications_repository import SupabaseNotificationsRepository

        client = MagicMock()
        client.count.return_value = 1
        repo = SupabaseNotificationsRepository(client)

        self.assertEqual(repo.unread_count("user-1"), 1)
        client.count.assert_called_once_with("notifications", recipient_id="user-1", read_at="is.null")
        repo.mark_read("user-1", "notice-1")
        self.assertEqual(client.update.call_args.args[1], {
            "recipient_id": "user-1", "id": "notice-1", "read_at": "is.null",
        })


if __name__ == "__main__":
    unittest.main()
