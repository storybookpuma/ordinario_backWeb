from datetime import datetime, timedelta, timezone
import re
from uuid import UUID

from flask import Blueprint, current_app, jsonify, request
from flask_jwt_extended import jwt_required

from ..utils.api import get_int_arg, get_json_body, get_string_field, json_error, rate_limit
from ..utils.session import profile_hidden, get_basic_user, get_repositories
from ..utils.timestamp_cursor import encode_timestamp_cursor, parse_timestamp_cursor


bp = Blueprint("profile_journal", __name__)
KINDS = {"all", "review", "rating", "play"}
_EVENT_KIND_IDS = {1, 2, 3}
_MIN_EVENT_ID = str(UUID(int=0))
_BEFORE_RFC3339 = re.compile(
    r"(?P<instant>[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2})"
    r"(?:\.(?P<fraction>[0-9]+))?"
    r"(?P<zone>[Zz]|[+-][0-9]{2}:[0-5][0-9])"
)


def _journal_before(value):
    match = _BEFORE_RFC3339.fullmatch(value) if len(value) <= 64 else None
    if not match:
        raise ValueError("Expected a timezone-qualified RFC3339 instant")
    fraction = match["fraction"] or ""
    microseconds = int(fraction[:6].ljust(6, "0"))
    # PostgreSQL timestamps are discrete microseconds. Round an exclusive
    # sub-microsecond boundary up to keep the preceding stored instant eligible.
    if fraction[6:].strip("0"):
        microseconds += 1
    zone = match["zone"].upper().replace("Z", "+00:00")
    instant = datetime.fromisoformat(f"{match['instant']}{zone}").astimezone(timezone.utc)
    cutoff = instant + timedelta(microseconds=microseconds)
    # All UUIDs and all real event kinds compare >= (zero UUID, 0); a
    # strict tuple comparison cannot admit a row at this exact cutoff.
    return cutoff.isoformat(), _MIN_EVENT_ID, 0


def _journal_cursor(value):
    if value and value.startswith("v3:"):
        if len(value) > 128:
            raise ValueError("Invalid cursor length")
        timestamp, row_id, kind = value[3:].split("|")
        parsed_time, parsed_id = parse_timestamp_cursor(f"v2:{timestamp}|{row_id}")
        event_kind = int(kind)
        if event_kind not in _EVENT_KIND_IDS:
            raise ValueError("Invalid event kind")
        return parsed_time, parsed_id, event_kind

    legacy = parse_timestamp_cursor(value)
    if legacy is None:
        return None
    timestamp, row_id = legacy
    if row_id is None:
        raise ValueError("Missing row identity")
    # Historic ordering was (timestamp, id); all new kinds are greater than 0.
    return timestamp, row_id, 0


def _encode_journal_cursor(row):
    token = encode_timestamp_cursor(row["occurred_at"], row["id"])
    return f"v3:{token[3:]}|{row['event_kind']}"


def _item(row):
    return {
        "id": row["id"],
        "kind": row["kind"],
        "entityType": row["entity_type"],
        "entityId": row["entity_id"],
        "occurredAt": row["occurred_at"],
        "name": row["name"],
        "image": row["image"],
        "artist": row["artist"],
        "rating": row["rating"],
        "text": row["review_text"],
        "reviewTitle": row.get("review_title"),
        "source": row["source"],
    }


@bp.get("/profile/journal")
@jwt_required()
@rate_limit(90)
def journal():
    kind = request.args.get("kind", "all")
    if kind not in KINDS:
        return json_error("Tipo de actividad inválido.", 400)

    before = request.args.get("before")
    cursor_param = request.args.get("cursor")
    if before is not None and cursor_param is not None:
        return json_error("Envía before o cursor, no ambos.", 400, code="conflicting_pagination")
    if before is not None:
        try:
            cursor = _journal_before(before)
        except (ValueError, OverflowError):
            return json_error("Fecha límite inválida. Usa RFC3339 con zona horaria.", 400, code="invalid_before")
    else:
        try:
            cursor = _journal_cursor(cursor_param)
        except (ValueError, TypeError, OverflowError):
            return json_error("Cursor inválido.", 400)

    limit = get_int_arg("limit", 20, minimum=1, maximum=50)
    repos = get_repositories()
    user = get_basic_user(repos)
    if not user:
        return json_error("Perfil no encontrado.", 404)

    page_options = {"cursor": cursor}
    if not current_app.config.get("SPOTIFY_PERSONAL_FEATURES", True):
        page_options["own_activity_only"] = True
    rows = repos.profile_journal.list_page(user["_id"], kind, limit + 1, **page_options)
    page = rows[:limit]
    next_cursor = _encode_journal_cursor(page[-1]) if len(rows) > limit else None
    payload = {
        "items": [_item(row) for row in page],
        "nextCursor": next_cursor,
        "hasMore": next_cursor is not None,
    }
    if before is not None:
        payload["appliedBefore"] = cursor[0]
    return jsonify(payload)


@bp.route("/profile/featured-review", methods=["GET", "PUT", "DELETE"])
@jwt_required()
@rate_limit(60)
def featured_review():
    repos = get_repositories()
    user = get_basic_user(repos)
    if not user:
        return json_error("Perfil no encontrado.", 404)

    user_id = user["_id"]
    if request.method == "GET":
        return jsonify({"reviewId": repos.profile_journal.featured_id(user_id)})
    if request.method == "DELETE":
        repos.profile_journal.clear_featured(user_id)
        return jsonify({"reviewId": None})

    try:
        review_id = str(UUID(get_string_field(get_json_body(), "reviewId", max_length=36)))
    except ValueError:
        return json_error("ID de reseña inválido.", 400)
    if not repos.profile_journal.set_featured(user_id, review_id):
        return json_error("Reseña no encontrada.", 404)
    return jsonify({"reviewId": review_id})


@bp.get("/public_profile/<username>/featured-review")
@jwt_required(optional=True)
@rate_limit(60)
def public_featured_review(username):
    repos = get_repositories()
    user = repos.users.find_by_username(username.strip(), include_social=False)
    if not user or profile_hidden(repos, user["_id"]):
        return json_error("Perfil no encontrado.", 404)

    review_id = repos.profile_journal.featured_id(user["_id"])
    rows = repos.profile_journal.list_page(user["_id"], "review", 1, review_id=review_id) if review_id else []
    return jsonify({"review": _item(rows[0]) if rows else None})
