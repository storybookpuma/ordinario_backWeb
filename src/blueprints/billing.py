import hmac
from datetime import datetime, timezone
from uuid import UUID

import requests
from flask import Blueprint, current_app, jsonify, request
from flask_jwt_extended import get_jwt_identity, jwt_required

from ..services.entitlements import plus_status
from ..services.revenuecat import InvalidCustomerInfo, delivery_from_event, fetch_customer_snapshot
from ..utils.api import json_error
from ..utils.cache import (
    invalidate_after_write,
    invalidate_user_profile_caches,
    invalidate_user_session_caches,
)
from ..utils.dates import parse_datetime

bp = Blueprint("billing", __name__)

RECONCILE_EVENTS = frozenset({
    "INITIAL_PURCHASE", "RENEWAL", "PRODUCT_CHANGE", "UNCANCELLATION",
    "NON_RENEWING_PURCHASE", "EXPIRATION", "BILLING_ISSUE", "CANCELLATION",
    "REFUND", "SUBSCRIPTION_EXTENDED", "SUBSCRIPTION_PAUSED", "TRANSFER",
})


def _repos():
    return current_app.extensions["repositories"]


def _cache():
    return current_app.extensions.get("cache")


def _current_user():
    identity = get_jwt_identity()
    return _repos().users.find_by_identity(identity)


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
    return any(hmac.compare_digest(expected.encode(), candidate.encode()) for candidate in candidates if candidate)


def _invalidate_user_caches(user):
    cache = _cache()
    if not cache or not user:
        return
    user_id = user.get("_id") or user.get("id")
    email = user.get("email")
    invalidate_after_write(
        "billing state",
        lambda: invalidate_user_session_caches(cache, email=email, user_id=user_id),
        lambda: cache.delete_prefix(f"mobile:premium:v9:{user_id}:"),
        lambda: invalidate_user_profile_caches(cache, user_id),
        lambda: cache.delete(f"premium_dashboard:{user_id}"),
        lambda: cache.delete(f"premium_taste_profile:{user_id}"),
    )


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


def _known_uuid(value):
    try:
        return str(UUID(value)) if isinstance(value, str) else None
    except ValueError:
        return None


def _users_for_delivery(event):
    if event.get("type") == "TRANSFER":
        source = event.get("transferred_from")
        target = event.get("transferred_to")
        candidates = (source if isinstance(source, list) else []) + (target if isinstance(target, list) else [])
    else:
        candidates = [event.get("app_user_id") or event.get("appUserId")]
    users = []
    seen = set()
    for candidate in candidates:
        user_id = _known_uuid(candidate)
        if user_id and user_id not in seen:
            seen.add(user_id)
            user = _repos().users.find_by_id(user_id, include_social=False)
            if user:
                users.append(user)
    return users


def _reconcile_customer(user, delivery=None):
    user_id = str(user.get("_id") or user.get("id"))
    config = current_app.config
    source = current_app.extensions["supabase"]
    if delivery is not None:
        prior = source.select_one("subscription_events", revenuecat_event_id=delivery["id"], columns="user_id,reconciled_at")
        if prior and (str(prior["user_id"]) != user_id or prior.get("reconciled_at")):
            return user

    snapshot_ms, active, expires_at, store, started_at = fetch_customer_snapshot(
        config["REVENUECAT_API_KEY"], user_id, config["REVENUECAT_PLUS_ENTITLEMENT_ID"],
        allow_sandbox=not config["IS_PRODUCTION"],
    )
    state = source.rpc("reconcile_revenuecat_entitlement", {
        "p_user_id": user_id, "p_snapshot_ms": snapshot_ms, "p_active": active,
        "p_expires_at": _iso(expires_at), "p_source": store, "p_started_at": _iso(started_at), "p_event": delivery,
    })
    if not state:
        return None
    if state["outcome"] == "applied":
        _invalidate_user_caches(user)
    return {**user, **{key: state[key] for key in ("plan", "plus_expires_at", "plus_started_at", "plus_source")}}


def _reconciliation_unavailable():
    return json_error("No se pudo sincronizar la suscripción por el momento.", 503, code="billing_retry")


@bp.route("/billing/webhook/revenuecat", methods=["POST"])
def revenuecat_webhook():
    if not _verify_revenuecat_webhook():
        return json_error("Webhook no autorizado.", 401, code="unauthorized_webhook")

    payload = request.get_json(silent=True)
    event = payload.get("event", payload) if isinstance(payload, dict) else None
    if not isinstance(event, dict) or not isinstance(event.get("type"), str):
        return json_error("Evento inválido.", 400, code="invalid_billing_event")

    if event["type"] not in RECONCILE_EVENTS:
        return jsonify({"ok": True, "ignored": True}), 200
    if current_app.config["IS_PRODUCTION"] and event.get("environment") == "SANDBOX":
        return jsonify({"ok": True, "ignored": True}), 200
    try:
        delivery_from_event(event)
    except InvalidCustomerInfo:
        return json_error("Evento inválido.", 400, code="invalid_billing_event")

    try:
        users = _users_for_delivery(event)
        if not users:
            return jsonify({"ok": True, "ignored": True}), 200
        if not current_app.config.get("REVENUECAT_API_KEY"):
            return _reconciliation_unavailable()
        transfer = event["type"] == "TRANSFER"
        results = [
            _reconcile_customer(user, delivery_from_event(event, user["_id"] if transfer else None))
            for user in users
        ]
    except (requests.RequestException, ValueError):
        current_app.logger.warning("RevenueCat reconciliation temporarily unavailable", exc_info=True)
        return _reconciliation_unavailable()
    except Exception:
        current_app.logger.exception("RevenueCat webhook processing failed")
        return _reconciliation_unavailable()
    if not transfer and results[0]:
        return jsonify({"ok": True, "status": plus_status(results[0])}), 200
    return jsonify({"ok": True}), 200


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

    try:
        user = _reconcile_customer(user)
    except Exception:
        current_app.logger.warning("RevenueCat subscriber sync failed", exc_info=True)
        return _reconciliation_unavailable()
    if not user:
        return json_error("Usuario no encontrado.", 404, code="user_not_found")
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
