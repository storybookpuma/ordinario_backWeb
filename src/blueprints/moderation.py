from flask import Blueprint, current_app, jsonify
from flask_jwt_extended import jwt_required

from ..services.posting import active_suspension
from ..utils.api import get_json_body, get_string_field, json_error, rate_limit
from ..utils.cache import (
    invalidate_after_write,
    invalidate_groups,
    invalidate_mobile_entity_public_cache,
)
from ..utils.session import get_basic_user, get_repositories

bp = Blueprint("moderation", __name__)
HISTORY_FIELDS = "content_type,id,content_id,entity_type,status,created_at,resolved_at,decision_note"


def actor_id():
    user = get_basic_user(get_repositories())
    return user["_id"] if user else None


@bp.get("/moderation/reports")
@jwt_required()
@rate_limit(90)
def my_reports():
    uid = actor_id()
    if not uid:
        return json_error("Sesión no disponible.", 401)
    db = current_app.extensions["supabase"]
    reported = db.select("content_reports", reporter_id=uid, columns=HISTORY_FIELDS,
                         order="created_at.desc,id.desc", limit=30)
    removals = db.select("content_reports", author_id=uid, content_type="comment", status="actioned",
                         columns="content_id,entity_type,resolved_at,decision_note", order="resolved_at.desc,id.desc", limit=30)
    removals = list({row["content_id"]: row for row in removals}.values())
    moderator = bool(db.select_one("review_moderators", user_id=uid))
    pending = db.rpc("pending_review_reports", {"p_actor": uid}) if moderator else []
    profiles = db.rpc("pending_profile_reports", {"p_actor": uid}) if moderator else []
    account = db.select_one("app_users", id=uid, columns="posting_suspended_until")
    response = jsonify(postingSuspendedUntil=active_suspension(account or {}), pendingProfiles=profiles,
                       reported=reported, removals=removals, canModerate=moderator, pending=pending)
    response.headers["Cache-Control"] = "private, no-store"
    return response


@bp.post("/profiles/<uuid:target>/report")
@jwt_required()
@rate_limit(20)
def report_profile(target):
    uid = actor_id()
    if not uid:
        return json_error("Sesión no disponible.", 401)
    if str(target) == str(uid):
        return json_error("No puedes reportar tu propio perfil.", 400)
    reason = get_string_field(get_json_body(), "reason", max_length=120)
    db = current_app.extensions["supabase"]
    if not db.rpc("report_songbox_profile", {"p_actor": uid, "p_target": str(target), "p_reason": reason}):
        return json_error("Perfil no disponible.", 404)
    return jsonify(message="Reporte recibido."), 201


@bp.post("/moderation/profile-reports/<uuid:report_id>/decision", defaults={"profile": True})
@bp.post("/moderation/reports/<uuid:report_id>/decision", defaults={"profile": False})
@jwt_required()
@rate_limit(60)
def decide_report(report_id, profile):
    uid = actor_id()
    if not uid:
        return json_error("Sesión no disponible.", 401)
    data = get_json_body()
    decision = data.get("decision")
    note = get_string_field(data, "note", max_length=300)
    if decision not in (("reviewed", "dismissed") if profile else ("actioned", "dismissed")):
        return json_error("Decisión inválida.", 400)
    db = current_app.extensions["supabase"]
    result = db.rpc("decide_profile_report" if profile else "resolve_review_report", {"p_actor": uid, "p_report": str(report_id),
                                              "p_decision": decision, "p_note": note})
    errors = {
        "forbidden": ("Sin permiso para resolver este reporte.", 403),
        "closed": ("Otro moderador ya resolvió este reporte.", 409),
        "missing": ("Reporte no encontrado.", 404),
        "unavailable": ("El contenido ya no está disponible. Puedes desestimar el reporte.", 409),
        "invalid": ("Revisa el motivo de la decisión.", 400),
    }
    if result.get("error"):
        return json_error(*errors[result["error"]])
    if decision == "actioned":
        cache = current_app.extensions["cache"]
        kind, entity = result["entityType"], result["entityId"]
        invalidate_after_write("review moderation",
                               lambda: invalidate_groups(cache, f"charts:top_rated:v2:{kind}:"),
                               lambda: cache.delete_prefix(f"comments:{kind}:{entity}:"),
                               lambda: invalidate_mobile_entity_public_cache(cache, kind, entity),
                               lambda: cache.delete_prefix("activity:"), lambda: cache.delete_prefix("mobile:profile:"),
                               lambda: cache.delete_prefix("mobile:home:"), lambda: cache.delete_prefix("taste_wall:"),
                               lambda: cache.delete_prefix("wrapped:monthly:"))
    return jsonify(status=decision)
