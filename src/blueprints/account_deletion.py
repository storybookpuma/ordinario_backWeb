import hmac
import os
import re
import secrets

import click
from flask import Blueprint, current_app, jsonify, make_response, render_template, request, session
from flask_jwt_extended import get_jwt_identity, jwt_required
from redis.exceptions import RedisError
from requests import HTTPError, RequestException
from werkzeug.security import check_password_hash, generate_password_hash

from ..utils.api import get_json_body, json_error, rate_limit
from ..services.monthly_wrapped import wrapped_cache_prefix
from ..utils.cache import MOBILE_CACHE_VERSION, invalidate_user_session_caches

bp = Blueprint("account_deletion", __name__, cli_group=None)
DUMMY_HASH = generate_password_hash(secrets.token_urlsafe(32))
AVATAR_BUCKET = os.getenv("SUPABASE_BUCKET_PROFILE_PICTURES", "profile-pictures")


def delete_object(db, bucket, path):
    try:
        db.delete_storage(bucket, path)
    except HTTPError as error:
        response = error.response
        if response is not None:
            if response.status_code == 404:
                return
            if response.status_code == 400 and response.json().get("error") in ("not_found", "NoSuchKey"):
                return
        raise


def clear_account_views(uid):
    cache = current_app.extensions["cache"]
    invalidate_user_session_caches(cache, user_id=uid)
    cache.delete(f"session_subject:{uid}")
    for key in (f"premium_dashboard:{uid}", f"premium_taste_profile:{uid}", f"badges:{uid}", f"public-badges:{uid}"):
        cache.delete(key)
    for prefix in ("activity:", "comments:", "charts:", "mobile:home:", "mobile:profile:",
                   "mobile:entity_public:", "entity_state:", "search:v3:profile-candidates:", "taste_wall:",
                   f"mobile:premium:{MOBILE_CACHE_VERSION}:{uid}:", f"badges:{uid}:", wrapped_cache_prefix(uid)):
        cache.delete_prefix(prefix)


def finish_cleanup(db, row):
    uid = str(row["user_id"])
    clear_account_views(uid)
    avatar = row.get("avatar") or ""
    prefix = db.public_storage_url(AVATAR_BUCKET, "")
    if avatar.startswith(prefix):
        path = avatar[len(prefix):]
        if re.fullmatch(r"user_[0-9a-f]{32}\.(png|jpe?g|gif|webp)", path, re.I):
            delete_object(db, AVATAR_BUCKET, path)
    bucket = current_app.config["SPOTIFY_IMPORT_BUCKET"]
    while objects := db.list_storage(bucket, prefix=uid + "/"):
        for obj in objects:
            name = obj["name"]
            if not re.fullmatch(r"[0-9a-f]{32}", name):
                raise ValueError("Ruta de importación inesperada")
            delete_object(db, bucket, f"{uid}/{name}")
    db.delete("account_deletion_cleanup", user_id=uid)


@bp.cli.command("retry-account-cleanup")
def retry_account_cleanup():
    db = current_app.extensions["supabase"]
    failures = 0
    for row in db.select("account_deletion_cleanup", limit=100, order="created_at.asc"):
        try:
            finish_cleanup(db, row)
        except (RequestException, RedisError, ValueError):
            failures += 1
    if failures:
        raise click.ClickException(f"{failures} bajas pendientes de limpieza de archivos.")


def erase_account(user, password):
    if not isinstance(password, str) or not 1 <= len(password) <= 128:
        return False
    if not check_password_hash(user["password"] if user else DUMMY_HASH, password) or not user:
        return False
    db = current_app.extensions["supabase"]
    uid = str(user["_id"])
    if not db.rpc("delete_songbox_account", {"p_user_id": uid, "p_password_hash": user["password"]}):
        return False
    try:
        cache = current_app.extensions["cache"]
        invalidate_user_session_caches(cache, email=user["email"])
        cache.delete(f"session_subject:{user['email']}")
        row = db.select_one("account_deletion_cleanup", user_id=uid)
        if row:
            finish_cleanup(db, row)
    except (RequestException, RedisError, ValueError):
        current_app.logger.warning("Limpieza de archivos de una baja pendiente de reintento")
    return True


@bp.delete("/account")
@jwt_required()
@rate_limit(5)
def delete_account():
    data = get_json_body()
    users = current_app.extensions["repositories"].users
    if data.get("confirm") is not True:
        return json_error("Confirma la eliminación de la cuenta.", 400)
    if not erase_account(users.find_by_identity(get_jwt_identity()), data.get("password")):
        return json_error("Revisa tu contraseña e inténtalo de nuevo.", 403)
    return jsonify(message="Tu cuenta se eliminó.")


def web_page(error=None, done=False, status=200):
    response = make_response(render_template("delete_account.html", error=error, done=done), status)
    response.headers.update({"Cache-Control": "no-store", "Referrer-Policy": "no-referrer",
                             "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'"})
    return response


@bp.get("/account/delete")
def deletion_form():
    session["delete_csrf"] = secrets.token_urlsafe(32)
    return web_page()


@bp.post("/account/delete")
@rate_limit(5)
def web_delete_account():
    token = request.form.get("csrf", "")
    expected = session.get("delete_csrf")
    if not expected or not hmac.compare_digest(expected.encode(), token.encode()):
        return web_page("Vuelve a abrir esta página para iniciar otra solicitud.", status=400)
    if request.form.get("confirm") != "yes":
        return web_page("Confirma que deseas eliminar tu cuenta.", status=400)
    email = request.form.get("email", "").strip().lower()
    users = current_app.extensions["repositories"].users
    user = users.find_by_email(email) if 0 < len(email) <= 120 else None
    if not erase_account(user, request.form.get("password")):
        return web_page("Revisa el correo y la contraseña.", status=403)
    session.pop("delete_csrf", None)
    return web_page(done=True)
