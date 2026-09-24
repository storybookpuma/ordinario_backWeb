import importlib
import os
import time
import unittest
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
        cls.app_module.app.config["TESTING"] = True

    def setUp(self):
        from src.utils.cache import TimedCache

        self.app = self.app_module.app
        self.old_repos = self.app.extensions["repositories"]
        self.old_cache = self.app.extensions["cache"]
        self.users = IdentityUsers()
        self.favorites = MagicMock()
        self.favorites.exists.return_value = False
        self.favorites.list_for_user.return_value = []
        self.ratings = MagicMock()
        self.ratings.find_user_rating.return_value = {"rating": 8}
        self.reviews = MagicMock()
        self.reviews.list_for_user.return_value = []
        self.repos = SimpleNamespace(
            users=self.users, favorites=self.favorites, ratings=self.ratings,
            reviews=self.reviews, notifications=MagicMock(), music_signals=MagicMock(),
        )
        self.app.extensions["repositories"] = self.repos
        self.app.extensions["cache"] = TimedCache()
        self.client = self.app.test_client()

    def tearDown(self):
        self.app.extensions["repositories"] = self.old_repos
        self.app.extensions["cache"] = self.old_cache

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
        self.favorites.remove_for_user.assert_called_once_with("user-1", "track")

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


if __name__ == "__main__":
    unittest.main()
