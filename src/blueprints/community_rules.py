from flask import Blueprint, current_app, jsonify
from flask_jwt_extended import get_jwt_identity, jwt_required

from ..utils.api import get_json_body, get_string_field, json_error, rate_limit

bp = Blueprint("community_rules", __name__)
RULES_VERSION = "2026-12-11.2"
RULES = [
    {
        "title": "Reseñas y respuestas",
        "body": "Filtramos amenazas, ataques personales y spam. Si moderación retira dos publicaciones tuyas en 30 días, se suspende tu permiso de publicar durante 24 horas. Desde la tercera, cada retiro en ese periodo supone 7 días. Puedes consultar las decisiones en Ajustes → Reportes.",
    },
    {
        "title": "Habla de la música",
        "body": "Cuenta qué te hizo sentir la canción, el álbum o el artista. Puedes discrepar sin insultar, acosar, discriminar ni amenazar a nadie.",
    },
    {
        "title": "Respeta la privacidad",
        "body": "Evita publicar datos personales de otras personas o hacerte pasar por ellas.",
    },
    {
        "title": "Escribe con tu propia voz",
        "body": "Comparte tu experiencia. Evita el plagio, la publicidad, el spam y las campañas para manipular calificaciones.",
    },
    {
        "title": "Cuida la comunidad",
        "body": "Puedes reportar una reseña o un perfil y bloquear a otra persona. El equipo de moderación puede retirar reseñas que incumplan estas normas.",
    },
]


def has_accepted_rules(user):
    return user.get("community_rules_version") == RULES_VERSION


def rules_required():
    return json_error("Acepta las normas de la comunidad para publicar.", 428,
                      code="community_rules_required")


@bp.get("/community-rules")
@jwt_required()
@rate_limit(60)
def read_rules():
    users = current_app.extensions["repositories"].users
    user = users.find_basic_by_identity(get_jwt_identity())
    if not user:
        return json_error("Usuario no encontrado.", 404)
    response = jsonify(version=RULES_VERSION, sections=RULES, accepted=has_accepted_rules(user))
    response.headers["Cache-Control"] = "private, no-store"
    return response


@bp.put("/community-rules/accept")
@jwt_required()
@rate_limit(20)
def accept_rules():
    version = get_string_field(get_json_body(), "version", max_length=40)
    if version != RULES_VERSION:
        return json_error("Las normas cambiaron. Lee la versión actual antes de aceptar.", 409,
                          code="community_rules_changed")
    users = current_app.extensions["repositories"].users
    user = users.find_basic_by_identity(get_jwt_identity())
    if not user or not users.accept_community_rules(user["_id"], version):
        return json_error("Usuario no encontrado.", 404)
    return jsonify(version=version, accepted=True)
