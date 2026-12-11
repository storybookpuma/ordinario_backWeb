import re
import unicodedata
from datetime import datetime, timezone

from requests import HTTPError

from ..utils.api import json_error


ABUSE = re.compile(
    r"\b(?:te voy a matar|voy a matarte|ojala te mueras|matate|suicidate|"
    r"kill yourself|i will kill you|eres (?:un |una )?(?:idiota|imbecil|basura|pendejo|pendeja)|"
    r"muerte a (?:los|las|todos)|puto de mierda|hijo de puta)\b"
)
PROMOTION = re.compile(r"\b(?:gana dinero rapido|seguidores gratis|compra seguidores|free followers)\b")
LINK = re.compile(r"(?:https?://|www\.)", re.I)


def visible_text(field):
    normalized = unicodedata.normalize("NFKD", field.casefold())
    return "".join(char for char in normalized if unicodedata.category(char) not in {"Mn", "Cf"}).strip()


def check_text(*fields):
    parts = [visible_text(field) for field in fields if field]
    if not all(parts):
        return json_error("Escribe un texto visible.", 422, code="post_empty")
    clean = " ".join(parts)
    words = re.sub(r"[\W_]+", " ", clean).strip()
    if ABUSE.search(words):
        return json_error("Revisa el texto. Evita amenazas y ataques personales.", 422, code="post_blocked")
    if PROMOTION.search(words) or len(LINK.findall(clean)) >= 3:
        return json_error("Revisa los enlaces y elimina el contenido promocional.", 422, code="post_spam")
    return None


def active_suspension(user):
    until = user.get("posting_suspended_until")
    if until and datetime.fromisoformat(until.replace("Z", "+00:00")) > datetime.now(timezone.utc):
        return until
    return None


def posting_failure(error):
    if not isinstance(error, HTTPError) or error.response is None:
        return None
    try:
        reason = error.response.json().get("message")
    except (ValueError, AttributeError):
        return None
    if reason == "posting_suspended":
        return json_error("Publicación suspendida temporalmente. Consulta Ajustes → Reportes.", 403,
                          code="posting_suspended")
    if reason == "repeated_post":
        return json_error("Ya publicaste este texto varias veces. Espera un minuto.", 429, code="repeated_post")
    return None
