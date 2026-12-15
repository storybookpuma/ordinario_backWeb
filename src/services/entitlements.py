from datetime import datetime, timezone

from ..utils.dates import parse_datetime


def is_plus_user(user, *, now=None):
    if not user or user.get("plan") != "plus":
        return False

    expires_at = parse_datetime(user.get("plus_expires_at"))
    if not expires_at:
        return True

    return expires_at > (now or datetime.now(timezone.utc))


def plus_status(user, *, now=None):
    expires_at = parse_datetime((user or {}).get("plus_expires_at"))
    return {
        "plan": (user or {}).get("plan") or "free",
        "is_plus": is_plus_user(user, now=now),
        "plus_expires_at": expires_at.isoformat() if expires_at else None,
        "plus_started_at": (user or {}).get("plus_started_at"),
        "plus_source": (user or {}).get("plus_source") or "manual" if (user or {}).get("plan") == "plus" else None,
    }
