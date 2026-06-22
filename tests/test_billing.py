import importlib
import os
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace


os.environ.setdefault("JWT_SECRET_KEY", "test-jwt-secret")
os.environ.setdefault("SECRET_KEY", "test-secret")
os.environ.setdefault("SUPABASE_URL", "https://example.supabase.co")
os.environ.setdefault("SUPABASE_SERVICE_ROLE_KEY", "test-service-role-key")
os.environ.setdefault("CREATE_DB_INDEXES", "false")


class FakeCache:
    def __init__(self):
        self.deleted = []
        self.values = {}

    def get(self, key):
        return self.values.get(key)

    def set(self, key, value, ttl=None):
        self.values[key] = value

    def delete(self, key):
        self.deleted.append(key)
        self.values.pop(key, None)

    def delete_prefix(self, prefix):
        self.deleted.append(prefix)
        for key in list(self.values):
            if key.startswith(prefix):
                self.values.pop(key, None)

    def increment(self, key, ttl=None):
        self.values[key] = int(self.values.get(key, 0)) + 1
        return self.values[key]

    def clear(self):
        self.values.clear()
        self.deleted.clear()


class FakeSupabaseClient:
    def __init__(self):
        self.inserted = []

    def insert_one(self, table, payload):
        self.inserted.append((table, payload))
        return {"id": "event-1", **payload}


class FakeUsersRepository:
    def __init__(self):
        future = datetime.now(timezone.utc) + timedelta(days=30)
        self.users = {
            "user-1": {
                "_id": "user-1",
                "id": "user-1",
                "email": "plus@example.com",
                "username": "Plus",
                "plan": "plus",
                "plus_expires_at": future.isoformat(),
            },
            "user-2": {
                "_id": "user-2",
                "id": "user-2",
                "email": "free@example.com",
                "username": "Free",
                "plan": "free",
                "plus_expires_at": None,
            },
            "user-3": {
                "_id": "user-3",
                "id": "user-3",
                "email": "expired@example.com",
                "username": "Expired",
                "plan": "plus",
                "plus_expires_at": (datetime.now(timezone.utc) - timedelta(days=1)).isoformat(),
            },
        }

    def find_by_id(self, user_id):
        return self.users.get(str(user_id))

    def find_by_email(self, email):
        return next((user for user in self.users.values() if user["email"] == email), None)

    def find_by_identity(self, identity):
        if "@" in str(identity):
            return self.find_by_email(identity)
        return self.find_by_id(identity)

    def find_basic_by_identity(self, identity):
        return self.find_by_identity(identity)

    def update_by_id(self, user_id, update):
        self.users[str(user_id)].update(update["$set"])
        return [self.users[str(user_id)]]


class BillingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app_module = importlib.import_module("src.app")
        cls.app_module.app.config["TESTING"] = True

    def setUp(self):
        self.users = FakeUsersRepository()
        self.supabase = FakeSupabaseClient()
        self.cache = FakeCache()
        self.repos = SimpleNamespace(users=self.users)
        self.app_module.app.extensions["repositories"] = self.repos
        self.app_module.app.extensions["supabase"] = self.supabase
        self.app_module.app.extensions["cache"] = self.cache
        self.app_module.app.config["REVENUECAT_WEBHOOK_AUTH_KEY"] = "webhook-secret"
        self.app_module.app.config["ADMIN_API_KEY"] = "admin-secret"
        self.client = self.app_module.app.test_client()
        with self.app_module.app.app_context():
            self.free_token = self.app_module.create_access_token(identity="free@example.com")

    def auth_headers(self):
        return {"Authorization": f"Bearer {self.free_token}"}

    def test_billing_status_respects_expired_plus(self):
        with self.app_module.app.app_context():
            from src.services.entitlements import is_plus_user

            self.assertTrue(is_plus_user(self.users.find_by_id("user-1")))
            self.assertFalse(is_plus_user(self.users.find_by_id("user-3")))

    def test_revenuecat_webhook_activates_plus(self):
        expires_at_ms = int((datetime.now(timezone.utc) + timedelta(days=30)).timestamp() * 1000)
        response = self.client.post(
            "/billing/webhook/revenuecat",
            headers={"Authorization": "Bearer webhook-secret"},
            json={
                "event": {
                    "id": "rc-event-1",
                    "type": "INITIAL_PURCHASE",
                    "app_user_id": "user-2",
                    "store": "APP_STORE",
                    "product_id": "songbox_plus_monthly",
                    "transaction_id": "tx-1",
                    "original_transaction_id": "otx-1",
                    "expiration_at_ms": expires_at_ms,
                }
            },
        )

        self.assertEqual(response.status_code, 200)
        user = self.users.find_by_id("user-2")
        self.assertEqual(user["plan"], "plus")
        self.assertEqual(user["plus_source"], "app_store")
        self.assertEqual(self.supabase.inserted[0][0], "subscription_events")
        self.assertIn("session_user:free@example.com", self.cache.deleted)

    def test_revenuecat_webhook_expires_plus(self):
        response = self.client.post(
            "/billing/webhook/revenuecat",
            headers={"Authorization": "Bearer webhook-secret"},
            json={"event": {"id": "rc-event-2", "type": "EXPIRATION", "app_user_id": "user-1", "store": "APP_STORE"}},
        )

        self.assertEqual(response.status_code, 200)
        user = self.users.find_by_id("user-1")
        self.assertEqual(user["plan"], "free")
        self.assertIsNone(user["plus_expires_at"])

    def test_admin_can_enable_manual_plus(self):
        response = self.client.post(
            "/admin/users/user-2/plus",
            headers={"X-Admin-API-Key": "admin-secret"},
            json={"enabled": True, "reason": "promo"},
        )

        self.assertEqual(response.status_code, 200)
        user = self.users.find_by_id("user-2")
        self.assertEqual(user["plan"], "plus")
        self.assertEqual(user["plus_source"], "manual")

    def test_admin_endpoint_rejects_missing_key(self):
        response = self.client.post("/admin/users/user-2/plus", json={"enabled": True})

        self.assertEqual(response.status_code, 401)


if __name__ == "__main__":
    unittest.main()
