"""Normalize current RevenueCat Customer Info without inferring access from a webhook."""

from datetime import datetime, timezone
from urllib.parse import quote

import requests

from ..utils.dates import parse_datetime


class InvalidCustomerInfo(ValueError):
    pass


def _timestamp(value):
    if value is None:
        return None
    parsed = parse_datetime(value)
    if not parsed:
        raise InvalidCustomerInfo("Invalid subscription date")
    return parsed


def _mapping(value):
    if not isinstance(value, dict):
        raise InvalidCustomerInfo("Invalid subscriber structure")
    return value


def _int_ms(value):
    if not isinstance(value, int) or isinstance(value, bool) or not 0 < value <= 253402300799999:
        raise InvalidCustomerInfo("Invalid RevenueCat timestamp")
    return value


def delivery_from_event(event, user_id=None):
    delivery = {key: event.get(key) for key in (
        "id", "store", "type", "product_id", "transaction_id", "original_transaction_id", "environment",
    ) if isinstance(event.get(key), str)}
    delivery_id = delivery.get("id", "")
    if not delivery_id.strip() or len(delivery_id) > 200:
        raise InvalidCustomerInfo("Missing event ID")
    # RevenueCat transfers are one delivery affecting potentially multiple accounts.
    # Each account must be reconciled independently and retried safely.
    if user_id is not None:
        delivery["id"] = f"transfer:{delivery_id}:{user_id}"
    delivery["occurred_at"] = datetime.fromtimestamp(_int_ms(event.get("event_timestamp_ms")) / 1000, tz=timezone.utc).isoformat()
    return delivery


def fetch_customer_snapshot(api_key, user_id, entitlement_id, *, allow_sandbox):
    response = requests.get(
        f"https://api.revenuecat.com/v1/subscribers/{quote(str(user_id), safe='')}",
        headers={"Authorization": f"Bearer {api_key}"},
        timeout=(4, 10),
    )
    response.raise_for_status()
    payload = _mapping(response.json())
    stamp = _int_ms(payload.get("request_date_ms"))
    subscriber = _mapping(payload.get("subscriber"))
    entitlement = _mapping(subscriber.get("entitlements")).get(entitlement_id)
    if entitlement is None:
        return stamp, False, None, "revenuecat", None

    entitlement = _mapping(entitlement)
    if "expires_date" not in entitlement:
        raise InvalidCustomerInfo("Missing entitlement expiration")
    expiration = _timestamp(entitlement["expires_date"])
    grace = _timestamp(entitlement.get("grace_period_expires_date"))
    effective_expiration = max(filter(None, (expiration, grace)), default=None) if expiration else None
    started = _timestamp(entitlement.get("purchase_date"))
    product = entitlement.get("product_identifier")
    if not isinstance(product, str) or not product:
        raise InvalidCustomerInfo("Missing entitlement product")
    source_info = _mapping(subscriber.get("subscriptions", {})).get(product)
    if not source_info:
        purchases = _mapping(subscriber.get("non_subscriptions", {})).get(product, [])
        if not isinstance(purchases, list):
            raise InvalidCustomerInfo("Invalid non-subscription purchase list")
        options = [_mapping(purchase) for purchase in purchases]
        # A lifetime entitlement can have multiple purchases; only use the one
        # matching RevenueCat's entitlement to resolve its environment.
        matches = [purchase for purchase in options if started and _timestamp(purchase.get("purchase_date")) == started]
        source_info = matches[0] if len(matches) == 1 else None
    source_info = _mapping(source_info or {})
    sandbox = source_info.get("is_sandbox")
    if not allow_sandbox and sandbox is not False:
        # Avoid revoking a live entitlement that might be hidden by a sandbox
        # value, or activating one whose environment cannot be established.
        raise InvalidCustomerInfo("Could not confirm a production entitlement")
    source = source_info.get("store")
    if source not in {"app_store", "play_store"}:
        source = "revenuecat"
    active = effective_expiration is None or effective_expiration > datetime.now(timezone.utc)
    return stamp, active, effective_expiration, source, started
