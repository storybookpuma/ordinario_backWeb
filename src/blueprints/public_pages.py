import hmac
import secrets
from uuid import uuid4

from flask import (
    Blueprint,
    current_app,
    make_response,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from itsdangerous import BadData, URLSafeTimedSerializer
from marshmallow import ValidationError, validate
from requests import RequestException

from ..utils.api import rate_limit
from .community_rules import RULES

bp = Blueprint("public_pages", __name__)
PAGES = {
    "privacy": ("Privacidad", "Política de privacidad"),
    "terms": ("Términos", "Términos de uso"),
    "guidelines": ("Normas", "Normas de la comunidad"),
    "support": ("Soporte", "Ayuda y soporte"),
}
TOPICS = {
    "account": "Acceso a mi cuenta",
    "privacy": "Privacidad y datos personales",
    "moderation": "Revisar una decisión de moderación",
    "technical": "Problema técnico",
    "other": "Otra consulta",
}


def support_signer():
    return URLSafeTimedSerializer(current_app.secret_key, salt="support-form")


def page(name, *, error=None, status=200, receipt=None, ticket=None):
    token = None
    if name == "support":
        session.setdefault("support_csrf", secrets.token_urlsafe(32))
        token = support_signer().dumps([session["support_csrf"], ticket or str(uuid4())])
    response = make_response(render_template(
        "public_page.html", page=name, pages=PAGES, topics=TOPICS, rules=RULES,
        error=error, receipt=receipt, contact=current_app.config["SUPPORT_EMAIL"],
        operator=current_app.config["SONGBOX_OPERATOR"], token=token,
    ), status)
    response.headers.update({
        "Cache-Control": "no-store",
        "Referrer-Policy": "no-referrer",
        "Content-Security-Policy": "default-src 'none'; style-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'",
    })
    return response


@bp.get("/privacy")
def privacy():
    return page("privacy")


@bp.get("/terms")
def terms():
    return page("terms")


@bp.get("/community-guidelines")
def guidelines():
    return page("guidelines")


@bp.get("/support")
def support():
    return page("support", receipt=session.pop("support_receipt", None))


@bp.post("/support")
@rate_limit(5)
def submit_support():
    try:
        csrf, ticket = support_signer().loads(request.form.get("csrf", ""), max_age=3600)
    except BadData:
        return page("support", error="El formulario caducó. Revisa los datos y vuelve a enviarlo.", status=400)
    if not hmac.compare_digest(csrf, session.get("support_csrf", "")):
        return page("support", error="Vuelve a abrir el formulario para enviar tu solicitud.", status=400)
    email = request.form.get("email", "").strip()
    topic = request.form.get("topic", "")
    message = request.form.get("message", "").strip()
    try:
        validate.Email()(email)
    except ValidationError:
        return page("support", error="Escribe un correo válido para recibir respuesta.", status=400)
    if len(email) > 254 or topic not in TOPICS or not 1 <= len(message) <= 2000 or "\x00" in message:
        return page("support", error="Revisa el correo, el motivo y el mensaje de hasta 2000 caracteres.", status=400)
    try:
        current_app.extensions["supabase"].upsert_many("support_requests", [{
            "id": ticket, "email": email, "topic": topic, "message": message,
        }], on_conflict="id", ignore_duplicates=True)
    except RequestException:
        return page("support", error="No pudimos confirmar la recepción. Inténtalo de nuevo.", status=503, ticket=ticket)
    session["support_receipt"] = ticket
    return redirect(url_for(".support"), code=303)
