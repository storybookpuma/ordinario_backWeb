import importlib
import os
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import requests

from src.utils.cache import TimedCache

os.environ.setdefault("JWT_SECRET_KEY", "test-jwt-secret")
os.environ.setdefault("SECRET_KEY", "test-secret")
os.environ.setdefault("SUPABASE_URL", "https://example.supabase.co")
os.environ.setdefault("SUPABASE_SERVICE_ROLE_KEY", "test-service-role-key")
os.environ.setdefault("CREATE_DB_INDEXES", "false")

A = "885e663a-4995-4af3-81f8-0729594856d2"
B = "74ce1456-c9d4-4fb4-b457-adcf5c5789a5"
FUTURE = datetime.now(timezone.utc) + timedelta(days=20)
PAST = datetime.now(timezone.utc) - timedelta(days=3)
STAMP = 1795000000000
RC_HEADERS = {"Authorization": "Bearer webhook-secret"}


def info(*, future=FUTURE, grace=None, sandbox=False, stamp=STAMP):
    return {
        "request_date_ms": stamp,
        "subscriber": {
            "entitlements": {"plus": {
                "expires_date": future.isoformat() if future else None,
                "grace_period_expires_date": grace.isoformat() if grace else None,
                "purchase_date": PAST.isoformat(),
                "product_identifier": "songbox_plus_monthly",
            }},
            "subscriptions": {"songbox_plus_monthly": {"store": "app_store", "is_sandbox": sandbox}},
        },
    }


class BillingTests(unittest.TestCase):
    def setUp(self):
        module = importlib.import_module("src.app")
        self.users = MagicMock()
        self.accounts = {
            A: {"_id": A, "email": "fixture-a@example.invalid", "plan": "free"},
            B: {"_id": B, "email": "fixture-b@example.invalid", "plan": "free"},
        }
        self.users.find_by_id.side_effect = lambda user_id, **_: self.accounts.get(user_id)
        self.users.find_by_identity.side_effect = self.accounts.get
        self.supabase = MagicMock()
        self.supabase.select_one.return_value = None
        self.supabase.rpc.return_value = {
            "outcome": "applied", "plan": "plus", "plus_source": "app_store",
            "plus_started_at": PAST.isoformat(), "plus_expires_at": FUTURE.isoformat(),
        }
        self.cache = TimedCache()
        self.app = module.create_app({
            "TESTING": True, "IS_PRODUCTION": False, "REVENUECAT_PLUS_ENTITLEMENT_ID": "plus",
            "REVENUECAT_WEBHOOK_AUTH_KEY": "webhook-secret", "REVENUECAT_API_KEY": "fake-secret-only",
            "ADMIN_API_KEY": "admin-secret",
        }, repos=SimpleNamespace(users=self.users), cache=self.cache)
        self.app.extensions["supabase"] = self.supabase
        self.client = self.app.test_client()
        with self.app.app_context():
            self.session = {"Authorization": "Bearer " + module.create_session_token(A)}
        self.get = self.enterContext(patch("src.services.revenuecat.requests.get"))
        self.get.return_value.json.return_value = info()

    def event(self, event_type="RENEWAL", **extra):
        event = {"id": "delivery-1", "type": event_type, "app_user_id": A,
                 "environment": "PRODUCTION", "store": "APP_STORE", "event_timestamp_ms": STAMP - 12345}
        return self.client.post("/billing/webhook/revenuecat", headers=RC_HEADERS, json={"event": {**event, **extra}})

    def test_old_expiry_uses_current_snapshot_and_never_expires_a_live_renewal(self):
        key = f"session_user:{A}"
        self.cache.set(key, {"plan": "free"}, ttl=120)
        response = self.event("EXPIRATION", expiration_at_ms=STAMP - 20000)
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.json["status"]["is_plus"])
        self.assertIsNone(self.cache.get(key))
        args = self.supabase.rpc.call_args.args
        self.assertEqual(args[0], "reconcile_revenuecat_entitlement")
        self.assertTrue(args[1]["p_active"])
        self.assertEqual(args[1]["p_snapshot_ms"], STAMP)
        self.assertEqual(args[1]["p_event"]["type"], "EXPIRATION")
        self.users.update_by_id.assert_not_called()

    def test_duplicate_does_not_fetch_or_apply_again(self):
        self.supabase.select_one.return_value = {"user_id": A, "reconciled_at": PAST.isoformat()}
        self.assertEqual(self.event().status_code, 200)
        self.get.assert_not_called()
        self.supabase.rpc.assert_not_called()

    def test_webhook_only_revokes_when_provider_confirms_no_active_right(self):
        self.get.return_value.json.return_value = info(future=PAST)
        self.supabase.rpc.return_value = {"outcome": "applied", "plan": "free", "plus_source": None,
                                          "plus_expires_at": None, "plus_started_at": None}
        response = self.event("EXPIRATION")
        self.assertEqual(response.status_code, 200)
        self.assertFalse(response.json["status"]["is_plus"])
        self.assertFalse(self.supabase.rpc.call_args.args[1]["p_active"])

    def test_grace_period_is_preserved(self):
        self.get.return_value.json.return_value = info(future=PAST, grace=FUTURE)
        self.assertEqual(self.event("BILLING_ISSUE").status_code, 200)
        self.assertEqual(self.supabase.rpc.call_args.args[1]["p_expires_at"], FUTURE.isoformat())
        self.assertTrue(self.supabase.rpc.call_args.args[1]["p_active"])

    def test_webhook_retries_on_provider_failure_and_malformed_snapshot(self):
        self.get.side_effect = requests.Timeout("fixture")
        self.assertEqual(self.event().status_code, 503)
        self.get.side_effect = None
        payload = info()
        payload["subscriber"]["entitlements"]["plus"]["expires_date"] = "not-a-date"
        self.get.return_value.json.return_value = payload
        self.assertEqual(self.event().status_code, 503)
        self.supabase.rpc.assert_not_called()

    def test_webhook_retries_on_db_failure(self):
        self.supabase.rpc.side_effect = requests.ConnectionError("fixture")
        self.assertEqual(self.event().status_code, 503)
        self.supabase.rpc.side_effect = None
        self.assertEqual(self.event().status_code, 200)
        self.assertEqual(self.supabase.rpc.call_count, 2)

    def test_sync_uses_the_same_ordered_write_without_a_delivery(self):
        response = self.client.post("/billing/sync", headers=self.session)
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.json["is_plus"])
        self.assertIsNone(self.supabase.rpc.call_args.args[1]["p_event"])

    def test_known_accounts_in_transfer_reconcile_once_each_with_independent_keys(self):
        response = self.event("TRANSFER", transferred_from=["$RCAnonymousID:fixture", A], transferred_to=[B, A])
        self.assertEqual(response.status_code, 200)
        calls = [entry.args[1] for entry in self.supabase.rpc.call_args_list]
        self.assertEqual([call["p_user_id"] for call in calls], [A, B])
        self.assertEqual([call["p_event"]["id"] for call in calls], [f"transfer:delivery-1:{A}", f"transfer:delivery-1:{B}"])

    def test_sandbox_never_applies_to_production(self):
        self.app.config["IS_PRODUCTION"] = True
        self.assertEqual(self.event(environment="SANDBOX").json, {"ok": True, "ignored": True})
        self.get.assert_not_called()
        self.get.return_value.json.return_value = info(sandbox=True)
        self.assertEqual(self.client.post("/billing/sync", headers=self.session).status_code, 503)
        self.supabase.rpc.assert_not_called()

    def test_invalid_or_unauthorized_events_do_not_mutate(self):
        self.assertEqual(self.client.post("/billing/webhook/revenuecat", json={}).status_code, 401)
        self.assertEqual(self.event(id="").status_code, 400)
        self.assertEqual(self.event(event_timestamp_ms=None).status_code, 400)
        self.assertEqual(self.event("TEST").status_code, 200)
        self.assertEqual(self.event(app_user_id="$RCAnonymousID:fixture").status_code, 200)
        self.supabase.rpc.assert_not_called()

    def test_admin_and_expiration_still_work(self):
        self.accounts[A].update(plan="plus", plus_expires_at=PAST.isoformat())
        self.assertFalse(self.client.get("/billing/status", headers=self.session).json["is_plus"])
        path = f"/admin/users/{A}/plus"
        self.assertEqual(self.client.post(path, json={"enabled": True}).status_code, 401)
        response = self.client.post(path, headers={"X-Admin-API-Key": "admin-secret"}, json={"enabled": True})
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.json["is_plus"])
        self.assertEqual(response.json["plus_source"], "manual")
