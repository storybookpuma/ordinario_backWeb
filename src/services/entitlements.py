from datetime import datetime, timezone


def parse_datetime(value):
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return None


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
