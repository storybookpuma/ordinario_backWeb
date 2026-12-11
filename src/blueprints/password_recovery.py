import hashlib
import hmac
import re

from flask import Blueprint, current_app, jsonify, make_response, render_template, request
from redis.exceptions import RedisError
from werkzeug.security import generate_password_hash

from ..services.password_mail import digest_token, mail_configured, run_password_mail
from ..utils.api import get_json_body, get_string_field, json_error, rate_limit
from ..utils.cache import invalidate_after_write, invalidate_user_session_caches
from ..utils.jobs import create_queue, enqueue_job

bp = Blueprint("password_recovery", __name__)
ACK = "Si ese correo pertenece a una cuenta de SongBox, recibirás un enlace para cambiar tu contraseña."


@bp.post("/account/password-reset")
@rate_limit(8)
def request_password_reset():
    email = get_string_field(get_json_body(), "email", max_length=120).lower()
    if not re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+", email):
        return json_error("Revisa el formato del correo electrónico.", 400)
    config = current_app.config
    queue = create_queue(config.get("REDIS_URL"), name="account-mail") if mail_configured(config) else None
    if queue is None:
        return json_error("El servicio de recuperación está temporalmente indisponible.", 503)
    cache = current_app.extensions["cache"]
    key = hmac.new(config["SECRET_KEY"].encode(), email.encode(), hashlib.sha256).hexdigest()
    if cache.increment(f"password_reset_request:{key}", ttl=60) == 1:
        db = current_app.extensions["supabase"]
        user = db.select_one("app_users", email=email, columns="id")
        try:
            enqueue_job(queue, run_password_mail, user["id"] if user else None,
                        ttl=300, result_ttl=0, failure_ttl=3600, retry_intervals=[10, 60])
        except RedisError:
            cache.delete(f"password_reset_request:{key}")
            return json_error("No se pudo solicitar el correo. Inténtalo de nuevo.", 503)
    return jsonify(message=ACK), 202


def page(status=200, *, error=None, done=False, token=""):
    response = make_response(render_template("password_reset.html", error=error, done=done, token=token), status)
    response.headers.update({"Cache-Control": "no-store", "Referrer-Policy": "no-referrer",
                             "Content-Security-Policy": "default-src 'none'; script-src 'self'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'"})
    return response


@bp.get("/account/reset")
def reset_form():
    return page()


@bp.post("/account/reset/confirm")
@rate_limit(12)
def reset_password():
    token = request.form.get("token", "")
    invalid = "Este enlace ya se usó o caducó. Solicita otro desde el inicio de sesión."
    if not re.fullmatch(r"[A-Za-z0-9_-]{43}", token):
        return page(400, error=invalid)
    password = request.form.get("password", "")
    if not 8 <= len(password) <= 128 or password != password.strip():
        return page(400, error="Usa de 8 a 128 caracteres, sin espacios al principio o al final.", token=token)
    if password != request.form.get("confirmation"):
        return page(400, error="Las contraseñas no coinciden.", token=token)

    db = current_app.extensions["supabase"]
    rows = db.rpc("consume_password_reset", {"p_digest": digest_token(token), "p_hash": generate_password_hash(password)})
    if not rows:
        return page(400, error=invalid)
    cache = current_app.extensions["cache"]
    uid, email = rows[0]["user_id"], rows[0]["email"]
    invalidate_after_write("password reset", lambda: cache.delete(f"session_subject:{uid}"),
                           lambda: cache.delete(f"session_subject:{email}"),
                           lambda: invalidate_user_session_caches(cache, user_id=uid, email=email))
    return page(done=True)
