from datetime import datetime, timezone
import hmac
import os

import requests
from flask import Blueprint, current_app, jsonify, request
from flask_jwt_extended import get_jwt_identity, jwt_required

from ..services.entitlements import is_plus_user, parse_datetime, plus_status
from ..utils.cache import invalidate_user_profile_caches
from ..utils.api import internal_error, json_error

bp = Blueprint("billing", __name__)

PLUS_ENTITLEMENT_ID = os.getenv("REVENUECAT_PLUS_ENTITLEMENT_ID", "plus")
ACTIVE_EVENT_TYPES = {"INITIAL_PURCHASE", "RENEWAL", "PRODUCT_CHANGE", "UNCANCELLATION", "NON_RENEWING_PURCHASE"}
INACTIVE_EVENT_TYPES = {"EXPIRATION", "BILLING_ISSUE", "CANCELLATION", "REFUND"}


def _repos():
    return current_app.extensions["repositories"]


def _cache():
    return current_app.extensions.get("cache")


def _current_user():
    identity = get_jwt_identity()
    return _repos().users.find_by_identity(identity)


def _utc_from_ms(value):
    if value in (None, ""):
        return None
    try:
        return datetime.fromtimestamp(int(value) / 1000, tz=timezone.utc)
    except (TypeError, ValueError, OSError):
        return None


def _iso(value):
    if isinstance(value, datetime):
        return value.isoformat()
    return value


def _verify_revenuecat_webhook():
    expected = current_app.config.get("REVENUECAT_WEBHOOK_AUTH_KEY")
    if not expected:
        current_app.logger.warning("REVENUECAT_WEBHOOK_AUTH_KEY is unset; rejecting webhook")
        return False

    authorization = request.headers.get("Authorization", "")
    candidates = {
        request.headers.get("X-RevenueCat-Authorization"),
        request.headers.get("X-RevenueCat-Webhook-Secret"),
    }
    if authorization.startswith("Bearer "):
        candidates.add(authorization.removeprefix("Bearer ").strip())
    elif authorization:
        candidates.add(authorization.strip())
    return any(hmac.compare_digest(expected, c) for c in candidates if c)


def _invalidate_user_caches(user):
    cache = _cache()
    if not cache or not user:
        return
    user_id = user.get("_id") or user.get("id")
    email = user.get("email")
    if email:
        cache.delete(f"session_user:{email}")
        cache.delete(f"basic_user:{email}")
    if user_id:
        cache.delete(f"session_user:{user_id}")
        cache.delete(f"basic_user:{user_id}")
        cache.delete_prefix(f"mobile:premium:v9:{user_id}:")
        invalidate_user_profile_caches(cache, user_id)
        cache.delete(f"premium_dashboard:{user_id}")
        cache.delete(f"premium_taste_profile:{user_id}")


def _insert_subscription_event(user, event, event_type, store):
    client = current_app.extensions.get("supabase") or getattr(_repos().users, "client", None)
    if not client:
        return None

    event_id = event.get("id") or event.get("event_id")
    occurred_at = _utc_from_ms(event.get("event_timestamp_ms")) or _utc_from_ms(event.get("purchased_at_ms")) or datetime.now(timezone.utc)
    payload = {
        "user_id": str(user.get("_id") or user.get("id")),
        "store": store,
        "event_type": event_type.lower(),
        "product_id": event.get("product_id"),
        "transaction_id": event.get("transaction_id"),
        "original_transaction_id": event.get("original_transaction_id"),
        "revenuecat_event_id": event_id,
        "payload": event,
        "occurred_at": occurred_at.isoformat(),
    }
    try:
        return client.insert_one("subscription_events", payload)
    except Exception:
        current_app.logger.info("Subscription event already recorded or could not be inserted", exc_info=True)
        return None


def _apply_subscription_state(user, *, is_active, expires_at=None, source="manual", started_at=None):
    update = {
        "plan": "plus" if is_active else "free",
        "plus_expires_at": _iso(expires_at) if is_active else None,
        "plus_source": source if is_active else None,
    }
    if is_active and started_at:
        update["plus_started_at"] = _iso(started_at)
    _repos().users.update_by_id(user.get("_id") or user.get("id"), {"$set": update})
    user.update(update)
    _invalidate_user_caches(user)
    return user


def _store_from_event(event):
    store = (event.get("store") or "").lower()
    if store in {"app_store", "play_store"}:
        return store
    if "app" in store:
        return "app_store"
    if "play" in store or "google" in store:
        return "play_store"
    return "unknown"


def _process_revenuecat_event(event):
    app_user_id = event.get("app_user_id") or event.get("appUserId")
    if not app_user_id:
        return None, {"message": "Missing app_user_id.", "code": "missing_app_user_id"}, 400

    user = _repos().users.find_by_id(app_user_id)
    if not user:
        return None, {"message": "User not found.", "code": "user_not_found"}, 404

    event_type = (event.get("type") or "").upper()
    store = _store_from_event(event)
    expires_at = _utc_from_ms(event.get("expiration_at_ms"))
    started_at = _utc_from_ms(event.get("purchased_at_ms"))

    _insert_subscription_event(user, event, event_type or "unknown", store)

    if event_type in ACTIVE_EVENT_TYPES:
        source = "app_store" if store == "app_store" else "play_store" if store == "play_store" else "revenuecat"
        return _apply_subscription_state(user, is_active=True, expires_at=expires_at, source=source, started_at=started_at), None, 200

    if event_type in INACTIVE_EVENT_TYPES:
        now = datetime.now(timezone.utc)
        should_disable = event_type in {"EXPIRATION", "REFUND"} or (expires_at and expires_at <= now)
        if should_disable:
            return _apply_subscription_state(user, is_active=False, source=store), None, 200
        return user, None, 200

    return user, None, 200


@bp.route("/billing/webhook/revenuecat", methods=["POST"])
def revenuecat_webhook():
    if not _verify_revenuecat_webhook():
        return json_error("Webhook no autorizado.", 401, code="unauthorized_webhook")

    payload = request.get_json(silent=True) or {}
    event = payload.get("event") or payload
    try:
        user, error, status = _process_revenuecat_event(event)
    except Exception:
        current_app.logger.exception("RevenueCat webhook processing failed")
        return internal_error()
    if error:
        return jsonify(error), status
    return jsonify({"ok": True, "status": plus_status(user)}), status


@bp.route("/billing/status", methods=["GET"])
@jwt_required()
def billing_status():
    user = _current_user()
    if not user:
        return json_error("Usuario no encontrado.", 404, code="user_not_found")
    return jsonify(plus_status(user))


@bp.route("/billing/sync", methods=["POST"])
@jwt_required()
def billing_sync():
    user = _current_user()
    if not user:
        return json_error("Usuario no encontrado.", 404, code="user_not_found")

    api_key = current_app.config.get("REVENUECAT_API_KEY")
    if not api_key:
        return json_error("RevenueCat API key no configurada.", 503, code="revenuecat_not_configured")

    user_id = str(user.get("_id") or user.get("id"))
    try:
        response = requests.get(
            f"https://api.revenuecat.com/v1/subscribers/{user_id}",
            headers={"Authorization": f"Bearer {api_key}"},
            timeout=15,
        )
        response.raise_for_status()
    except requests.RequestException:
        current_app.logger.exception("RevenueCat subscriber sync failed")
        return internal_error("No se pudo sincronizar la suscripción.")

    subscriber = response.json().get("subscriber") or {}
    entitlement = (subscriber.get("entitlements") or {}).get(PLUS_ENTITLEMENT_ID) or {}
    expires_at = parse_datetime(entitlement.get("expires_date"))
    is_active = bool(entitlement) and (not expires_at or expires_at > datetime.now(timezone.utc))
    source = "app_store" if entitlement.get("store") == "app_store" else "play_store" if entitlement.get("store") == "play_store" else "revenuecat"
    user = _apply_subscription_state(user, is_active=is_active, expires_at=expires_at, source=source)
    return jsonify(plus_status(user))


@bp.route("/admin/users/<user_id>/plus", methods=["POST"])
def admin_set_plus(user_id):
    expected = current_app.config.get("ADMIN_API_KEY")
    provided = request.headers.get("X-Admin-API-Key") or request.headers.get("Authorization", "").removeprefix("Bearer ").strip()
    if not expected or provided is None or not hmac.compare_digest(expected, provided):
        return json_error("No autorizado.", 401, code="admin_unauthorized")

    body = request.get_json(silent=True) or {}
    user = _repos().users.find_by_id(user_id)
    if not user:
        return json_error("Usuario no encontrado.", 404, code="user_not_found")

    enabled = bool(body.get("enabled"))
    expires_at = parse_datetime(body.get("expires_at"))
    user = _apply_subscription_state(
        user,
        is_active=enabled,
        expires_at=expires_at,
        source="manual",
        started_at=datetime.now(timezone.utc) if enabled else None,
    )
    return jsonify(plus_status(user))
