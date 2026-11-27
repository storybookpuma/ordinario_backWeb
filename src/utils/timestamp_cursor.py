"""Stable timestamp/id pagination with backwards-compatible date-only cursors."""

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from uuid import UUID


_PREFIX = "v2:"


def _utc_timestamp(value, *, legacy=False):
    if isinstance(value, datetime):
        stamp = value
    else:
        try:
            stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            if not legacy:
                raise
            stamp = parsedate_to_datetime(value)
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=timezone.utc)
    return stamp.astimezone(timezone.utc).isoformat()


def parse_timestamp_cursor(value):
    """Return (UTC ISO timestamp, UUID or None); None means first page."""
    if value is None:
        return None
    if not value or len(value) > 128:
        raise ValueError("invalid cursor")
    if value.startswith(_PREFIX):
        timestamp, row_id = value[len(_PREFIX):].split("|")
        return _utc_timestamp(timestamp), str(UUID(row_id))
    return _utc_timestamp(value, legacy=True), None


def encode_timestamp_cursor(timestamp, row_id):
    return f"{_PREFIX}{_utc_timestamp(timestamp)}|{row_id}"


def timestamp_cursor_filters(cursor, column, *, ascending=False):
    if not cursor:
        return {}
    timestamp, row_id = parse_timestamp_cursor(cursor)
    comparison = "gt" if ascending else "lt"
    if row_id is None:
        # Legacy date cursors have no tie-breaker; preserve their strict boundary.
        return {column: f"{comparison}.{timestamp}"}
    return {"or": f"({column}.{comparison}.{timestamp},and({column}.eq.{timestamp},id.{comparison}.{row_id}))"}
