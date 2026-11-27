import hashlib
import logging
import secrets
from urllib.parse import urlsplit, urlunsplit

from flask import Blueprint, current_app, jsonify, make_response, redirect, render_template_string, request
from flask_jwt_extended import get_jwt_identity, jwt_required

from ..security import encrypt_token
from ..spotify_integration import create_spotify_oauth, get_spotify_redirect_uri
from ..utils.api import get_json_body, get_string_field, internal_error, json_error, rate_limit
from ..utils.cache import invalidate_after_write, invalidate_user_home_caches, invalidate_user_profile_caches, invalidate_user_session_caches
from ..utils.session import get_cache, get_repositories

bp = Blueprint("spotify_link", __name__)
logger = logging.getLogger(__name__)
LOOPBACK = {"127.0.0.1", "::1"}
LOCAL_PATH = "/auth/spotify/local"
PAGE = """<!doctype html><html lang="es"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Spotify · SongBox</title>
<main style="max-width:36rem;margin:4rem auto;padding:1rem;font:1.1rem system-ui">
<h1>{{ title }}</h1><p>{{ message }}</p>
{% if show_form %}<form method="post"><label for="code">Código de SongBox</label><br>
<input id="code" name="code" maxlength="10" required autocomplete="off" style="font:inherit;margin:0.5rem 0">
<br><button type="submit" style="font:inherit">Abrir Spotify</button></form>{% endif %}
</main></html>"""


def _page(title, message, *, show_form=False, status=200):
    response = make_response(render_template_string(PAGE, title=title, message=message, show_form=show_form), status)
    response.headers["Cache-Control"] = "no-store"
    response.headers["Referrer-Policy"] = "no-referrer"
    return response


def _attempt_key(attempt_id):
    return f"oauth:link:{hashlib.sha256(attempt_id.encode()).hexdigest()}"


def _local_page_url(redirect_uri):
    uri = urlsplit(redirect_uri)
    if not current_app.config["IS_PRODUCTION"] and uri.scheme == "http" and uri.hostname in LOOPBACK:
        return urlunsplit((uri.scheme, uri.netloc, LOCAL_PATH, "", ""))
    return None


@bp.post("/auth/spotify/link/start")
@jwt_required()
@rate_limit(20)
def start_link():
    subject = str(get_jwt_identity())
    user = get_repositories().users.find_basic_by_identity(subject)
    if not user:
        return json_error("Usuario no encontrado.", 404)

    try:
        redirect_uri = get_spotify_redirect_uri()
        local_url = _local_page_url(redirect_uri)
        if not local_url and urlsplit(redirect_uri).scheme != "https":
            return json_error("Configura un retorno HTTPS de Spotify o usa el navegador local de la computadora.", 503)

        state = secrets.token_urlsafe(32)
        attempt_id = secrets.token_urlsafe(32)
        auth_url = create_spotify_oauth(user["email"], redirect_uri).get_authorize_url(state=state)
        attempt_key = _attempt_key(attempt_id)
        cache = get_cache()
        ttl = current_app.config["SPOTIFY_STATE_MAX_AGE_SECONDS"]
        cache.set(attempt_key, {"user_id": str(user["_id"]), "subject": subject, "status": "pending"}, ttl=ttl)
        cache.set(f"oauth:state:{state}", {"link_key": attempt_key, "redirect_uri": redirect_uri}, ttl=ttl)

        result = {"attemptId": attempt_id, "expiresIn": ttl}
        if local_url:
            local_code = secrets.token_hex(5).upper()
            cache.set(f"oauth:local:{local_code}", auth_url, ttl=ttl)
            result["localBrowser"] = {"url": local_url, "code": local_code}
        else:
            result["authUrl"] = auth_url
        return jsonify(result), 200
    except (ValueError, RuntimeError):
        logger.exception("Spotify link could not be initialized")
        return json_error("Spotify no está configurado en este servidor.", 503)


@bp.route(LOCAL_PATH, methods=["GET", "POST"])
@rate_limit(30)
def local_browser():
    if request.remote_addr not in LOOPBACK or urlsplit(request.host_url).hostname not in LOOPBACK:
        return "", 404
    if not _local_page_url(get_spotify_redirect_uri()):
        return "", 404
    if request.method == "POST":
        code = request.form.get("code", "").strip().upper()
        auth_url = get_cache().pop(f"oauth:local:{code}") if len(code) == 10 and code.isalnum() else None
        if auth_url:
            response = redirect(auth_url, code=303)
            response.headers["Referrer-Policy"] = "no-referrer"
            response.headers["Cache-Control"] = "no-store"
            return response
        return _page("Conecta Spotify", "El código venció o no es válido. Solicita otro en SongBox.", show_form=True, status=400)
    return _page("Conecta Spotify", "Ingresa el código que aparece en la app.", show_form=True)


def complete_browser_link(link_key, redirect_uri, code):
    cache = get_cache()
    pending = cache.get(link_key)
    if not pending:
        return _page("El intento venció", "Vuelve a SongBox para iniciar otra conexión.", status=400)
    if not code:
        cache.set(link_key, {**pending, "status": "cancelled"}, ttl=60)
        return _page("Conexión cancelada", "Puedes volver a SongBox.")

    try:
        user = get_repositories().users.find_basic_by_id(pending["user_id"])
        if not user:
            raise ValueError("SongBox account no longer exists")
        tokens = create_spotify_oauth(user["email"], redirect_uri).get_access_token(code, as_dict=True, check_cache=False)
        credentials = {
            "spotify_access_token": encrypt_token(current_app, tokens["access_token"]),
            "spotify_refresh_token": encrypt_token(current_app, tokens.get("refresh_token")),
            "spotify_token_expires_at": tokens["expires_at"],
        }
        cache.set(
            link_key, {**pending, "status": "authorized", "credentials": credentials},
            ttl=current_app.config["SPOTIFY_STATE_MAX_AGE_SECONDS"],
        )
        return _page("Spotify autorizado", "Vuelve a SongBox para terminar la conexión.")
    except Exception:
        logger.exception("Spotify authorization failed")
        cache.set(link_key, {**pending, "status": "failed"}, ttl=60)
        return _page("Spotify no se pudo conectar", "Vuelve a SongBox para reintentar.", status=400)


@bp.post("/auth/spotify/link/status")
@jwt_required()
@rate_limit(60)
def link_status():
    attempt_id = get_string_field(get_json_body(), "attemptId", max_length=120)
    cache = get_cache()
    attempt_key = _attempt_key(attempt_id)
    attempt = cache.get(attempt_key)
    if not attempt or attempt["subject"] != str(get_jwt_identity()):
        return json_error("El intento de conexión venció o no existe.", 404)
    if attempt["status"] != "authorized":
        return jsonify({"status": attempt["status"]}), 200

    claimed = cache.pop(attempt_key)
    if not claimed:
        return json_error("El intento ya se procesó. Actualiza tu perfil.", 409)

    repos = get_repositories()
    user_id = claimed["user_id"]
    try:
        updated = repos.users.update_by_id(user_id, {"$set": claimed["credentials"]})
        if not updated:
            return json_error("Usuario no encontrado.", 404)
    except Exception:
        logger.exception("Could not save Spotify credentials")
        return internal_error("No se pudo guardar la conexión con Spotify.")
    invalidate_after_write(
        "Spotify connection",
        lambda: invalidate_user_session_caches(cache, email=updated[0].get("email"), user_id=user_id),
        lambda: invalidate_user_home_caches(cache, user_id),
        lambda: invalidate_user_profile_caches(cache, user_id),
    )
    cache.set(attempt_key, {"user_id": user_id, "subject": claimed["subject"], "status": "connected"}, ttl=60)
    return jsonify({"status": "connected"}), 200
