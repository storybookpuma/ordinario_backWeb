import hashlib
import hmac
import logging
import os
import secrets
import uuid
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from urllib.parse import urlencode

import requests
import spotipy
from dotenv import load_dotenv
from flask import Blueprint, Flask, current_app, g, jsonify, redirect, request
from flask_cors import CORS
from flask_jwt_extended import (
    JWTManager,
    create_access_token,
    get_jwt,
    get_jwt_identity,
    jwt_required,
)
from marshmallow import Schema, ValidationError, fields
from redis.exceptions import RedisError
from werkzeug.local import LocalProxy
from werkzeug.security import check_password_hash, generate_password_hash

from .blueprints import (
    account_deletion,
    activity,
    billing,
    comments,
    community_rules,
    favorites,
    mobile,
    moderation,
    notifications,
    password_recovery,
    profile_journal,
    public_pages,
    ratings,
    reviews,
    search,
    social,
    spotify_data,
    spotify_link,
    videos,
)
from .repositories.factory import create_repositories
from .security import encrypt_token
from .serializers import serialize_current_user, serialize_public_profile
from .services.catalog_cards import enrich_saved_favorites
from .services.community_ranking import cached_chart, chart_filters, filtered_chart
from .services.monthly_wrapped import build_monthly_wrapped, wrapped_cache_prefix
from .services.operations import dependency_status, operations_check
from .services.profile_counts import build_profile_counts
from .services.profile_metrics import compatibility_payload, unlocked_badges
from .spotify_integration import (
    create_spotify_oauth,
    get_spotify_redirect_uri,
    get_valid_spotify_token,
    parse_personal_features,
    spotify_personal_features_enabled,
)
from .utils.api import (
    get_int_arg,
    get_json_body,
    get_string_field,
    internal_error,
    json_error,
    rate_limit,
    retry_error,
)
from .utils.cache import (
    CacheBuildBusy,
    RedisCache,
    create_cache,
    invalidate_spotify_view_caches,
    invalidate_user_session_caches,
    scoped_key,
)
from .utils.catalog_market import get_catalog_market
from .utils.perf import elapsed_ms, log_perf, now_ms
from .utils.session import get_basic_user, get_session_user, profile_hidden

try:
    import sentry_sdk
    from sentry_sdk.integrations.flask import FlaskIntegration
except ImportError:  # pragma: no cover - optional in local dev
    sentry_sdk = None
    FlaskIntegration = None

load_dotenv()

logger = logging.getLogger(__name__)
core = Blueprint("core", __name__)
jwt = JWTManager()
repositories = LocalProxy(lambda: current_app.extensions["repositories"])
users_repository = LocalProxy(lambda: repositories.users)
comments_repository = LocalProxy(lambda: repositories.comments)
favorites_repository = LocalProxy(lambda: repositories.favorites)
ratings_repository = LocalProxy(lambda: repositories.ratings)


def is_allowed_frontend_return_url(return_url):
    if not return_url:
        return False

    if return_url.startswith("frontsb://"):
        return True
    if not current_app.config["IS_PRODUCTION"] and return_url.startswith(("exp://", "exps://")):
        return True
    return False


def build_frontend_redirect_url(return_url, params):
    base_url = return_url if is_allowed_frontend_return_url(return_url) else current_app.config["FRONTEND_DEEP_LINK"]
    separator = "&" if "?" in base_url else "?"
    return f"{base_url}{separator}{urlencode(params)}"


def create_session_token(user_id):
    return create_access_token(identity=str(user_id), expires_delta=timedelta(days=7),
                               additional_claims={"issued_at_precise": g.get("auth_started_at", datetime.now(timezone.utc).timestamp())})


def validate_password_strength(password):
    if len(password) < 8:
        raise ValidationError({"password": ["Debe tener al menos 8 caracteres."]})


def create_spotify_exchange_code(user_id, verifier_hash):
    code = secrets.token_urlsafe(32)
    current_app.extensions["spotify_auth_codes"].set(
        f"oauth:exchange:{code}",
        {"user_id": str(user_id), "verifier_hash": verifier_hash},
        ttl=current_app.config["SPOTIFY_EXCHANGE_CODE_MINUTES"] * 60,
    )
    return code


def get_user_favorites(user):
    if not user:
        return []
    return favorites_repository.list_for_user(user)


def favorite_key(item):
    return f"{item.get('entityType')}:{item.get('entityId')}"


@jwt.unauthorized_loader
def handle_missing_session(_reason):
    return json_error("Inicia sesión para continuar.", 401, code="session_required")


@jwt.invalid_token_loader
def handle_invalid_session(_reason):
    return json_error("La sesión no es válida.", 401, code="session_invalid")


@jwt.expired_token_loader
def handle_expired_session(_header, _payload):
    return json_error("La sesión expiró.", 401, code="session_expired")


@jwt.revoked_token_loader
def handle_revoked_session(_header, _payload):
    return json_error("La sesión ya se cerró.", 401, code="session_revoked")


@jwt.token_in_blocklist_loader
def check_if_token_revoked(jwt_header, jwt_payload):
    jti = jwt_payload.get("jti")
    if not jti:
        return False
    cache = current_app.extensions.get("cache")
    if not cache:
        if current_app.config["IS_PRODUCTION"]:
            raise RuntimeError("JWT revocation store is unavailable")
        return False
    identity = jwt_payload["sub"]
    revoked = f"jwt:blocklist:{jti}"
    key = f"session_subject:{identity}"
    # Read both on every request, in the same Redis round trip. A missing
    # subject is still resolved against the account store below.
    if isinstance(cache, RedisCache):
        auth_state = cache.get_many([revoked, key])
        if auth_state.get(revoked) is not None:
            return True
        since = auth_state.get(key)
    else:
        if cache.get(revoked) is not None:
            return True
        since = cache.get(key)
    if since is None:
        store = repositories.users
        since = store.session_subject_since(identity) if hasattr(type(store), "session_subject_since") else 0
        if since is None:
            return True
        cache.set(key, since, ttl=60)
    return jwt_payload.get("issued_at_precise", jwt_payload.get("iat", 0)) < since


def assign_request_id():
    g.auth_started_at = datetime.now(timezone.utc).timestamp()
    try:
        g.request_id = str(uuid.UUID(request.headers.get("X-Request-ID", "")))
    except ValueError:
        g.request_id = str(uuid.uuid4())
    g.request_started_at = now_ms()
    g.supabase_calls = 0
    g.supabase_duration_ms = 0.0


def add_request_id_header(response):
    if request.path.startswith("/public_profile/") or request.path == "/profile_details":
        response.vary.add("Authorization")
        response.headers["Cache-Control"] = "private, no-store"
    response.headers["X-Request-ID"] = getattr(g, "request_id", "")
    duration = elapsed_ms(getattr(g, "request_started_at", now_ms()))
    route = request.url_rule.rule if request.url_rule else "unmatched"
    if getattr(g, "supabase_calls", 0):
        log_perf("supabase_http", request_id=g.request_id, path=route,
                 calls=g.supabase_calls, duration_ms=round(g.supabase_duration_ms, 1))
    log_perf("http_request", request_id=g.get("request_id"), duration_ms=duration, method=request.method,
             path=route, status=response.status_code, calls=g.get("supabase_calls", 0))
    if response.status_code >= 500 or duration >= 1500:
        logger.warning("event=http_alert path=%s status=%d duration_ms=%s request_id=%s",
                       route, response.status_code, duration, g.get("request_id"))
    return response


def handle_validation_error(e):
    return json_error("Datos inválidos.", 400, code="validation_error", errors=e.messages)


def handle_not_found(_error):
    return json_error("Ruta no encontrada.", 404, code="not_found")


def handle_cache_unavailable(error):
    logger.warning("Redis unavailable", exc_info=error)
    return json_error("Servicio temporalmente no disponible.", 503, code="redis_unavailable")


def handle_unexpected_error(error):
    logger.exception("Unhandled server error", exc_info=error)
    return internal_error()

# Extensiones permitidas
ALLOWED_EXTENSIONS = {'png', 'jpg', 'jpeg', 'gif'}
IMAGE_SIGNATURES = {
    'png': (b'\x89PNG\r\n\x1a\n',),
    'jpg': (b'\xff\xd8\xff',),
    'jpeg': (b'\xff\xd8\xff',),
    'gif': (b'GIF87a', b'GIF89a'),
}

# Función para verificar si el archivo es válido
def allowed_file(filename):
    return '.' in filename and \
           filename.rsplit('.', 1)[1].lower() in ALLOWED_EXTENSIONS


def has_valid_image_signature(extension, file_bytes):
    signatures = IMAGE_SIGNATURES.get(extension, ())
    return any(file_bytes.startswith(signature) for signature in signatures)


def invalidate_user_cache(email=None, user_id=None):
    cache = current_app.extensions.get("cache")
    if not cache:
        return
    invalidate_user_session_caches(cache, email=email, user_id=user_id)
    if user_id:
        cache.delete(f"profile_details:{user_id}")


# Validación de datos de usuario con Marshmallow
class UserSchema(Schema):
    username = fields.Str(required=True)
    email = fields.Email(required=True)
    password = fields.Str(required=True)

user_schema = UserSchema()


@core.route('/healthz', methods=['GET'])
def healthz():
    return jsonify({"status": "ok", "request_id": getattr(g, "request_id", None)}), 200


@core.route('/readyz', methods=['GET'])
def readyz():
    dependencies = dependency_status()
    if "unavailable" in dependencies.values():
        return json_error("El servicio no está listo.", 503, code="not_ready", dependencies=dependencies)

    return jsonify({
        "status": "ready",
        "database_provider": "supabase",
        "dependencies": dependencies,
        "request_id": getattr(g, "request_id", None),
    }), 200


# ------------------------------ Rutas de Usuario ----------------------------------

def _is_unique_violation(error):
    response = error.response
    if response is None or response.status_code != 409:
        return False
    try:
        return response.json().get("code") == "23505"
    except ValueError:
        return False


# Endpoint para registro
@core.route('/register', methods=['POST'])
@rate_limit(8)
def register():
    data = get_json_body()
    username = get_string_field(data, 'username', max_length=40)
    email = get_string_field(data, 'email', max_length=120).lower()
    password = get_string_field(data, 'password', max_length=128)
    user_schema.load({"username": username, "email": email, "password": password})
    validate_password_strength(password)

    # Verificar si el usuario ya existe
    existing_user = users_repository.find_by_email(email)
    if existing_user:
        return jsonify({'message': 'El usuario ya está registrado'}), 400

    # Crear el usuario
    hashed_password = generate_password_hash(password)
    user = {
        'username': username,
        'email': email,
        'password': hashed_password,
        'profile_picture': None,
        'favorites': []
    }
    try:
        created_user = users_repository.create(user)
    except requests.HTTPError as error:
        if _is_unique_violation(error):
            return json_error("El nombre de usuario o el correo ya está en uso.", 409, code="account_exists")
        raise
    if getattr(created_user, 'inserted_id', None):
        user['_id'] = created_user.inserted_id

    # Crear el token JWT
    access_token = create_session_token(user['_id'])
    user_data = serialize_current_user(user)

    response = jsonify({'jwt': access_token, 'user': user_data})
    response.status_code = 201
    return response

# Endpoint para inicio de sesión
@core.route('/login', methods=['POST'])
@rate_limit(10)
def login():
    try:
        data = get_json_body()
        email = get_string_field(data, 'email', max_length=120).lower()
        password = get_string_field(data, 'password', max_length=128)

        # Validar si el usuario existe
        user = users_repository.find_by_email(email)
        if not user or not check_password_hash(user['password'], password):
            return jsonify({'message': 'Correo o contraseña incorrectos'}), 401

        # Crear un token JWT persistente para evitar pedir login en cada reinicio de app.
        jwt_token = create_session_token(user['_id'])

        # Devolver el token JWT y los datos del usuario
        user_data = serialize_current_user(user)
        return jsonify({
            "message": "Inicio de sesión exitoso",
            "jwt": jwt_token,
            "user": user_data
        }), 200

    except ValidationError as e:
        raise e
    except Exception:
        logger.exception("Error en login")
        return internal_error("Error al iniciar sesión.")

# Endpoint para iniciar la autenticación con Spotify
@core.route('/auth/spotify/start', methods=['POST'])
@jwt_required()
@rate_limit(20)
def auth_spotify():
    user = users_repository.find_basic_by_identity(get_jwt_identity())
    if not user:
        return json_error("Usuario no encontrado.", 404)
    return_url = get_string_field(get_json_body(), "return_url", required=False, max_length=1000)
    if return_url and not is_allowed_frontend_return_url(return_url):
        return json_error("Invalid Spotify return URL.", 400)
    try:
        state = secrets.token_urlsafe(32)
        verifier = secrets.token_urlsafe(32)
        sp_oauth = create_spotify_oauth(user["email"], get_spotify_redirect_uri())
        auth_url = sp_oauth.get_authorize_url(state=state)
        current_app.extensions["spotify_auth_codes"].set(f"oauth:state:{state}", {
            "user_id": str(user["_id"]), "return_url": return_url,
            "verifier_hash": hashlib.sha256(verifier.encode()).hexdigest(),
        }, ttl=current_app.config["SPOTIFY_STATE_MAX_AGE_SECONDS"])
        return jsonify({"authUrl": auth_url, "exchangeVerifier": verifier})
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    except RuntimeError:
        logger.exception("Spotify OAuth is not configured")
        return jsonify({"error": "Spotify no está disponible en este momento."}), 503

# Endpoint para manejar el callback de Spotify
@core.route('/callback')
def spotify_callback():
    code = request.args.get('code')
    state = request.args.get('state')

    if not state or (not code and not request.args.get('error')):
        return jsonify({"error": "Faltan los parámetros 'code' o 'state'."}), 400

    payload = current_app.extensions["spotify_auth_codes"].pop(f"oauth:state:{state}")
    if not payload:
        return json_error("Invalid or expired Spotify state.", 400)
    if payload.get("link_key"):
        return spotify_link.complete_browser_link(payload["link_key"], payload["redirect_uri"], code)
    if not code:
        return jsonify({"error": "Falta el parámetro 'code'."}), 400
    user = users_repository.find_basic_by_id(payload["user_id"])
    if not user:
        return json_error("Usuario no encontrado.", 404)
    return_url = payload.get("return_url")

    try:
        # Obtener el token de acceso de Spotify
        sp_oauth = create_spotify_oauth(user["email"], get_spotify_redirect_uri())
        token_info = sp_oauth.get_access_token(code, as_dict=True)

        # Actualizar los datos del usuario con los tokens de Spotify
        users_repository.update_by_id(
            user["_id"],
            {'$set': {
                'spotify_access_token': encrypt_token(current_app, token_info['access_token']),
                'spotify_refresh_token': encrypt_token(current_app, token_info.get('refresh_token')),
                'spotify_token_expires_at': token_info['expires_at']
            }}
        )

        invalidate_spotify_view_caches(
            current_app.extensions.get("cache"), user["_id"], email=user.get("email"), operation="Spotify callback",
        )
        exchange_code = create_spotify_exchange_code(user["_id"], payload["verifier_hash"])

        # Redirigir al frontend utilizando un deep link
        redirect_url = build_frontend_redirect_url(return_url, {"spotify_code": exchange_code})
        return redirect(redirect_url)

    except Exception:
        logger.exception("Error en el callback de Spotify")
        return jsonify({"error": "No se pudo completar la conexión con Spotify."}), 400


@core.route('/auth/spotify/exchange', methods=['POST'])
@rate_limit(20)
def exchange_spotify_auth_code():
    try:
        data = get_json_body()
        code = get_string_field(data, 'code', max_length=120)
        verifier = get_string_field(data, 'verifier', max_length=120)
        payload = current_app.extensions["spotify_auth_codes"].pop(f"oauth:exchange:{code}")
        if not payload:
            return jsonify({"message": "Código de autenticación inválido o expirado."}), 400

        if not hmac.compare_digest(payload["verifier_hash"], hashlib.sha256(verifier.encode()).hexdigest()):
            return json_error("Invalid authentication verifier.", 400)
        user = users_repository.find_by_id(payload["user_id"])
        if not user:
            return jsonify({"message": "Usuario no encontrado."}), 404

        token = create_session_token(user['_id'])
        return jsonify({"jwt": token, "user": serialize_current_user(user)}), 200
    except ValidationError:
        raise
    except Exception:
        logger.exception("Error exchanging Spotify auth code")
        return internal_error("Error al completar autenticación de Spotify.")


CONTENT_TYPE_MAP = {
    'png': 'image/png',
    'jpg': 'image/jpeg',
    'jpeg': 'image/jpeg',
    'gif': 'image/gif',
}


@core.route('/update_profile_picture', methods=['POST'])
@jwt_required()
@rate_limit(20)
def update_profile_picture():
    avatar_bucket = current_app.config["SUPABASE_BUCKET_PROFILE_PICTURES"]
    if 'profile_picture' not in request.files:
        return jsonify({'message': 'No se encontró el archivo en la solicitud'}), 400
    file = request.files['profile_picture']
    if file.filename == '':
        return jsonify({'message': 'No se seleccionó ningún archivo'}), 400
    if file and allowed_file(file.filename):
        extension = file.filename.rsplit('.', 1)[1].lower()
        user_identity = get_jwt_identity()
        filename = f"user_{uuid.uuid4().hex}.{extension}"

        supabase = current_app.extensions.get("supabase")
        if not supabase:
            return internal_error("Storage no disponible.")

        try:
            file_bytes = file.read(current_app.config["PROFILE_IMAGE_MAX_BYTES"] + 1)
            if len(file_bytes) > current_app.config["PROFILE_IMAGE_MAX_BYTES"]:
                return jsonify({'message': 'La imagen debe pesar máximo 5 MB.'}), 413
            if not has_valid_image_signature(extension, file_bytes):
                return jsonify({'message': 'El archivo no parece ser una imagen válida.'}), 400
            supabase.upload_storage(
                avatar_bucket,
                filename,
                file_bytes,
                content_type=CONTENT_TYPE_MAP.get(extension, "application/octet-stream"),
            )
            public_url = supabase.public_storage_url(avatar_bucket, filename)
        except Exception:
            logger.exception("Error al subir imagen a Supabase Storage")
            return internal_error("Error al subir la imagen.")

        user = users_repository.find_by_identity(user_identity)
        if user:
            old_picture_url = user.get('profile_picture')
            if old_picture_url and avatar_bucket in old_picture_url:
                try:
                    # Extract path after bucket name from public URL
                    # URL format: .../storage/v1/object/public/{bucket}/{path}
                    old_path = old_picture_url.split(f"/public/{avatar_bucket}/", 1)[-1]
                    if old_path and old_path != old_picture_url:
                        supabase.delete_storage(avatar_bucket, old_path)
                except Exception:
                    logger.exception("Error al eliminar imagen anterior de Storage")

            users_repository.update_by_id(
                user.get("_id") or user.get("id"),
                {'$set': {'profile_picture': public_url}}
            )
            invalidate_user_cache(user.get("email"), user.get("_id") or user.get("id"))
            return jsonify({'profile_picture': public_url}), 200
        else:
            return jsonify({'message': 'Usuario no encontrado'}), 404
    else:
        return jsonify({'message': 'Tipos de archivo permitidos: png, jpg, jpeg, gif'}), 400
    
@core.route('/update_username', methods=['POST'])
@jwt_required()
@rate_limit(20)
def update_username():
    data = get_json_body()
    new_username = get_string_field(data, 'username', max_length=40)
    user = users_repository.find_by_identity(get_jwt_identity())
    if not user:
        return jsonify({'message': 'Usuario no encontrado'}), 404
    if new_username == user.get("username"):
        return jsonify({'username': new_username}), 200

    if users_repository.find_by_username(new_username):
        return jsonify({'message': 'El nombre de usuario ya está en uso'}), 400

    user_id = user.get("_id") or user.get("id")
    try:
        users_repository.update_by_id(user_id, {'$set': {'username': new_username}})
    except requests.HTTPError as error:
        if _is_unique_violation(error):
            return json_error("El nombre de usuario ya está en uso.", 409, code="username_taken")
        raise
    invalidate_user_cache(user.get("email"), user_id)
    return jsonify({'username': new_username}), 200


@core.route('/unlink_spotify', methods=['POST'])
@jwt_required()
@rate_limit(10)
def unlink_spotify():
    return _clear_spotify_data(imports_only=False)


@core.delete('/spotify/imports')
@jwt_required()
@rate_limit(10)
def delete_spotify_imports():
    return _clear_spotify_data(imports_only=True)


def _clear_spotify_data(*, imports_only):
    user = users_repository.find_by_identity(get_jwt_identity())
    if not user:
        return jsonify({"message": "Usuario no encontrado"}), 404
    user_id = user.get("_id") or user["id"]
    try:
        cleared = users_repository.clear_spotify_data(user_id, imports_only=imports_only)
    except Exception:
        logger.exception("Spotify data cleanup failed")
        return json_error("No se pudo completar la eliminación. Inténtalo de nuevo.", 503,
                          code="spotify_cleanup_failed")
    if not cleared:
        return jsonify({"message": "Usuario no encontrado"}), 404
    invalidate_spotify_view_caches(
        current_app.extensions.get("cache"), user_id, email=user.get("email"), operation="Spotify cleanup",
    )
    if imports_only:
        return jsonify({"message": "Historial importado eliminado."}), 200
    return jsonify({"message": "Spotify desvinculado.", "spotify_connected": False}), 200


# ------------------------------ Endpoints de SearchScreen ----------------------------------

@core.route('/me', methods=['GET'])
@jwt_required()
def get_current_user():
    try:
        user = get_session_user(repositories)
        if not user:
            return jsonify({"message": "Usuario no encontrado."}), 404

        followers = users_repository.list_follower_ids(user["_id"])
        return jsonify({"user": serialize_current_user({**user, "followers": followers})}), 200

    except Exception:
        logger.exception("Error al obtener usuario actual")
        return internal_error("Error al obtener el usuario.")


@core.route('/logout', methods=['POST'])
@jwt_required()
@rate_limit(20)
def logout():
    try:
        jwt_data = get_jwt()
        jti = jwt_data.get("jti")
        if jti:
            cache = current_app.extensions.get("cache")
            if cache:
                exp = jwt_data.get("exp")
                now = int(datetime.now(timezone.utc).timestamp())
                ttl = max(1, exp - now) if exp else 7 * 24 * 3600
                cache.set(f"jwt:blocklist:{jti}", True, ttl=ttl)
        return jsonify({"message": "Sesión cerrada."}), 200
    except Exception:
        logger.exception("Error al cerrar sesión")
        return internal_error("Error al cerrar sesión.")


@core.route('/social/suggestions', methods=['GET'])
@jwt_required()
@rate_limit(60)
def social_suggestions():
    try:
        limit = get_int_arg('limit', 10, minimum=1, maximum=25)
        current_user = get_session_user(repositories)
        if not current_user:
            return jsonify({"message": "Usuario no encontrado."}), 404

        current_user_id = str(current_user["_id"])
        following_ids = set(str(user_id) for user_id in current_user.get("following", []) or [])
        blocked_user_ids = users_repository.blocked_user_ids(current_user_id)
        excluded_ids = blocked_user_ids | following_ids | {current_user_id}
        read_model_edges = users_repository.similarity_suggestions(current_user_id, limit=limit, excluded_ids=excluded_ids)
        if read_model_edges:
            favorites_by_user_id = favorites_repository.list_for_users([item["user"].get("_id") or item["user"].get("id") for item in read_model_edges])
            suggestions = []
            for item in read_model_edges:
                user = item["user"]
                edge = item["edge"]
                favorites = favorites_by_user_id.get(str(user.get("_id") or user.get("id")), [])
                profile = serialize_public_profile(user)
                profile["counts"] = {
                    "followers": user.get("followerCount", len(user.get("followers", []) or [])),
                    "following": user.get("followingCount", len(user.get("following", []) or [])),
                    "favorites": len(favorites),
                }
                profile["sharedFavoritesCount"] = edge.get("shared_favorites_count", 0)
                profile["reason"] = edge.get("reason") or "Gustos similares"
                suggestions.append(profile)
            return jsonify({"suggestions": suggestions, "source": "read_model"}), 200

        current_favorites = get_user_favorites(current_user)
        current_favorite_keys = {favorite_key(item) for item in current_favorites if item.get("entityId")}

        discovered_users = [
            user for user in users_repository.discover_profiles(limit=100)
            if str(user.get("_id") or user.get("id")) not in excluded_ids
        ]
        favorites_by_user_id = favorites_repository.list_for_users([user.get("_id") or user.get("id") for user in discovered_users])
        candidates = []
        for user in discovered_users:
            candidate_id = str(user.get("_id") or user.get("id"))
            favorites = favorites_by_user_id.get(candidate_id, [])
            candidate_keys = {favorite_key(item) for item in favorites if item.get("entityId")}
            shared_count = len(current_favorite_keys & candidate_keys)
            score = shared_count * 10 + min(len(favorites), 20)
            profile = serialize_public_profile(user)
            profile["counts"] = {
                "followers": user.get("followerCount", len(user.get("followers", []) or [])),
                "following": user.get("followingCount", len(user.get("following", []) or [])),
                "favorites": len(favorites),
            }
            profile["sharedFavoritesCount"] = shared_count
            profile["reason"] = f"{shared_count} favoritos en común" if shared_count else "Nuevo perfil para descubrir"
            candidates.append((score, profile))

        candidates.sort(key=lambda item: (-item[0], item[1]["id"]))
        suggestions = [profile for _, profile in candidates[:limit]]
        users_repository.upsert_similarity_edges(current_user_id, [
            {
                "neighbor_id": profile.get("id"),
                "score": score,
                "shared_favorites_count": profile.get("sharedFavoritesCount", 0),
                "reason": profile.get("reason"),
            }
            for score, profile in candidates[:50]
        ])
        return jsonify({"suggestions": suggestions, "source": "computed"}), 200

    except Exception:
        logger.exception("Error al obtener sugerencias sociales")
        return internal_error("Error al obtener sugerencias sociales.")



@core.route('/profile_details', methods=['GET'])
@jwt_required()
def get_profile_details():
    profile_id = request.args.get('profile_id')
    if not profile_id:
        return jsonify({"message": "Se requiere profile_id"}), 400

    try:
        if profile_hidden(repositories, profile_id):
            return jsonify({"message": "Perfil no disponible."}), 404
        cache_key = f"profile_details:{profile_id}"
        cached = current_app.extensions["cache"].get(cache_key)
        if cached is not None:
            return jsonify(cached), 200

        user = users_repository.find_by_id(profile_id, include_social=False)
        if not user:
            return jsonify({"message": "Perfil no encontrado"}), 404

        profile_data = serialize_public_profile(user, include_favorites=True)
        profile_data["favorites"], total = favorites_repository.list_with_total(user)
        profile_data["comments_enabled"] = True
        profile_data["counts"] = build_profile_counts(repositories, profile_id, favorite_total=total)
        current_app.extensions["cache"].set(cache_key, profile_data, ttl=120)
        return jsonify(profile_data), 200
    except Exception:
        logger.exception("Error al cargar perfil")
        return internal_error("Error al cargar el perfil.")


@core.route('/public_profile/<username>', methods=['GET'])
@jwt_required(optional=True)
@rate_limit(60)
def public_profile(username):
    username = (username or '').strip()
    if not username:
        return jsonify({"message": "Se requiere username"}), 400

    try:
        user = users_repository.find_by_username(username, include_social=False)
        if not user or profile_hidden(repositories, user["_id"]):
            return jsonify({"message": "Perfil no encontrado"}), 404

        favorites, total = favorites_repository.list_with_total(user, limit=24)
        profile_data = serialize_public_profile(user)
        profile_data["favorites"] = enrich_saved_favorites(
            favorites, repositories, current_app.extensions["cache"], get_catalog_market(),
        )
        profile_data["counts"] = build_profile_counts(repositories, user["_id"], favorite_total=total)
        return jsonify(profile_data), 200
    except Exception:
        logger.exception("Error al cargar perfil público")
        return internal_error("Error al cargar el perfil público.")


@core.route('/profile_compatibility', methods=['GET'])
@jwt_required()
@rate_limit(60)
def profile_compatibility():
    profile_id = request.args.get('profile_id')
    if not profile_id:
        return jsonify({"message": "Se requiere profile_id"}), 400

    try:
        current_user = get_basic_user(repositories)
        target_user = users_repository.find_basic_by_id(profile_id)
        if not current_user or not target_user or profile_hidden(repositories, target_user["_id"]):
            return jsonify({"message": "Perfil no encontrado"}), 404

        viewer, target = str(current_user["_id"]), str(target_user["_id"])
        metrics = users_repository.profile_overlap(viewer, target)
        return jsonify(compatibility_payload(metrics, same_user=viewer == target)), 200
    except Exception:
        logger.exception("Error al calcular compatibilidad")
        return internal_error("Error al calcular compatibilidad musical.")




@core.route('/spotify/currently_playing', methods=['GET'])
@jwt_required()
@rate_limit(60)
def spotify_currently_playing():
    access_token = get_valid_spotify_token(get_jwt_identity(), users_repository)
    if not access_token:
        return jsonify({
            'is_playing': False,
            'item': None,
            'requires_reconnect': True,
            'message': 'Conecta Spotify para ver lo que escuchas.',
        }), 200

    try:
        sp = spotipy.Spotify(auth=access_token, requests_timeout=15)
        current = sp.current_user_playing_track()
        if not current or not current.get('item'):
            return jsonify({'is_playing': False, 'item': None, 'requires_reconnect': False}), 200

        track = current['item']
        if track.get('type') != 'track' or not track.get('album'):
            return jsonify({
                'is_playing': current.get('is_playing', False),
                'item': None,
                'requires_reconnect': False,
                'message': 'El contenido actual no es una canción.',
            }), 200

        item = {
            'id': track['id'],
            'name': track['name'],
            'artists': [artist['name'] for artist in track['artists']],
            'album': track['album']['name'],
            'cover_image': track['album']['images'][0]['url'] if track['album']['images'] else None,
            'url': track['external_urls']['spotify'],
        }
        return jsonify({'is_playing': current.get('is_playing', False), 'item': item, 'requires_reconnect': False}), 200
    except spotipy.exceptions.SpotifyException as e:
        if e.http_status in (401, 403):
            return jsonify({
                'is_playing': False,
                'item': None,
                'requires_reconnect': True,
                'message': 'Vuelve a conectar Spotify para ver lo que escuchas.',
            }), 200
        logger.exception("Error de Spotify al obtener currently playing")
        return jsonify({'is_playing': False, 'item': None, 'requires_reconnect': False, 'message': 'Spotify no respondió.'}), 200
    except Exception:
        logger.exception("Error al obtener currently playing")
        return jsonify({'is_playing': False, 'item': None, 'requires_reconnect': False, 'message': 'Error al obtener la canción actual.'}), 200


@core.route('/charts/top_rated', methods=['GET'])
@jwt_required()
@rate_limit(60)
def top_rated_charts():
    entity_type = request.args.get('entityType', '').strip()
    limit = get_int_arg('limit', 20, minimum=1, maximum=50)

    if entity_type not in ('song', 'album', 'artist'):
        return json_error("Tipo de entidad inválido.", 400, code="invalid_entity_type")

    cache = current_app.extensions["cache"]
    try:
        filters = chart_filters(request.args)
    except ValueError:
        return json_error("Filtros de ranking inválidos.", 400, code="invalid_chart_filters")

    try:
        extra = {}
        if filters:
            page = filtered_chart(repositories, cache, entity_type, limit, filters)
            results = page["items"]
            extra = {"ranking": {"filters": filters, "genres": page["genres"], "decades": page["decades"]}}
        else:
            results = cached_chart(repositories, cache, entity_type, limit)
        if not spotify_personal_features_enabled():
            cards = enrich_saved_favorites(
                [{**item, "entityType": entity_type} for item in results],
                repositories, cache, get_catalog_market(),
            )
            results = [{key: value for key, value in card.items() if key != "entityType"} for card in cards]
        return jsonify({"entityType": entity_type, "items": results, **extra}), 200

    except CacheBuildBusy:
        return retry_error("El ranking se está actualizando.", "ranking_busy", 1)
    except Exception:
        logger.exception("Error al obtener charts")
        return json_error("El ranking no está disponible por el momento.", 503, code="ranking_unavailable")


@core.route('/wrapped/monthly', methods=['GET'])
@jwt_required()
@rate_limit(30)
def monthly_wrapped():
    current_user = get_session_user(repositories)
    if not current_user:
        return jsonify({"message": "Usuario no encontrado."}), 404

    month_param = request.args.get("month")
    try:
        start = (
            datetime.strptime(month_param, "%Y-%m").replace(tzinfo=timezone.utc)
            if month_param
            else datetime.now(timezone.utc).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        )
        if not (2 <= start.year <= 9998):
            raise ValueError("Month outside supported range")
    except ValueError:
        return json_error("Formato de mes inválido. Usa YYYY-MM.", 400, code="invalid_month")

    user_id = str(current_user["_id"])
    cache = current_app.extensions["cache"]
    cache_key = scoped_key(cache, wrapped_cache_prefix(user_id), f"{start:%Y-%m}")
    cached = cache.get(cache_key)
    if cached is not None:
        return jsonify(cached), 200

    try:
        wrapped = build_monthly_wrapped(repositories, user_id, start)
        cache.set(cache_key, wrapped, ttl=300)
        return jsonify(wrapped), 200
    except Exception:
        logger.exception("Error al obtener monthly wrapped")
        return internal_error("Error al obtener tu resumen mensual.")


@core.route('/badges', methods=['GET'])
@jwt_required()
@rate_limit(30)
def user_badges():
    current_user = get_basic_user(repositories)
    if not current_user:
        return jsonify({"message": "Usuario no encontrado."}), 404

    user_id = str(current_user["_id"])
    personal = spotify_personal_features_enabled()
    cache = current_app.extensions["cache"]
    cache_key = scoped_key(cache, f"badges:{user_id}:", "personal" if personal else "public")
    cached = cache.get(cache_key)
    if cached is not None:
        return jsonify({"badges": cached}), 200

    try:
        progress = users_repository.badge_progress(user_id)
        latest_import = repositories.spotify_import_batches.latest_completed_for_user(user_id) if personal else None
        badges = unlocked_badges(progress, latest_import)
        cache.set(cache_key, badges, ttl=300)
        return jsonify({"badges": badges}), 200
    except Exception:
        logger.exception("Error al obtener badges")
        return internal_error("Error al obtener tus badges.")


_SPOTIFY_PERSONAL_ENDPOINTS = frozenset({
    "core.auth_spotify", "core.spotify_callback", "core.exchange_spotify_auth_code",
    "core.spotify_currently_playing", "mobile.mobile_premium_insights",
})


def _gate_spotify_personal_routes():
    endpoint = request.endpoint or ""
    if (endpoint in _SPOTIFY_PERSONAL_ENDPOINTS or
            endpoint.startswith(("spotify_data.", "spotify_link."))):
        if not spotify_personal_features_enabled():
            return json_error("Las funciones personales de Spotify no están disponibles.", 403,
                              code="spotify_personal_features_disabled")
    return None


def create_app(config=None, *, repos=None, cache=None):
    """Create a Flask instance with its own configuration, repositories and cache."""
    from .config import Config

    application = Flask(__name__)
    application.config.from_object(Config)
    if config is not None:
        application.config.update(config)

    # Legacy listening analytics are isolated to fixture tests. A deployment
    # flag alone must never re-enable ingestion or profiling.
    application.config["SPOTIFY_PERSONAL_FEATURES"] = (
        application.testing and not application.config["IS_PRODUCTION"]
        and parse_personal_features(application.config.get("SPOTIFY_PERSONAL_FEATURES", True))
    )

    logging.basicConfig(level=logging.INFO)
    if not application.testing and os.getenv("SENTRY_DSN") and sentry_sdk and FlaskIntegration:
        sentry_sdk.init(
            dsn=os.getenv("SENTRY_DSN"),
            integrations=[FlaskIntegration()],
            traces_sample_rate=float(os.getenv("SENTRY_TRACES_SAMPLE_RATE", "0.05")),
            environment=os.getenv("ENVIRONMENT", "production"),
        )

    repos = repos if repos is not None else create_repositories(application)
    cache = cache if cache is not None else create_cache(
        application.config.get("REDIS_URL"), default_ttl=300,
        require_redis=application.config["IS_PRODUCTION"],
    )
    application.extensions.update(repositories=repos, cache=cache, spotify_auth_codes=cache)
    jwt.init_app(application)

    if application.config["CORS_ORIGINS"]:
        CORS(application, origins=application.config["CORS_ORIGINS"])
    elif not application.config["IS_PRODUCTION"]:
        CORS(application)
    else:
        raise RuntimeError("CORS_ORIGINS is required in production but was not provided.")

    application.before_request(assign_request_id)
    application.before_request(_gate_spotify_personal_routes)
    application.after_request(add_request_id_header)
    application.register_error_handler(ValidationError, handle_validation_error)
    application.register_error_handler(404, handle_not_found)
    application.register_error_handler(RedisError, handle_cache_unavailable)
    application.register_error_handler(500, handle_unexpected_error)

    for blueprint in (
        public_pages.bp, community_rules.bp, moderation.bp, account_deletion.bp, password_recovery.bp, activity.bp, billing.bp, comments.bp, favorites.bp, mobile.bp, notifications.bp,
        profile_journal.bp, ratings.bp, reviews.bp, search.bp, social.bp, spotify_data.bp, spotify_link.bp, videos.bp, core,
    ):
        application.register_blueprint(blueprint)
    from .services.regional_discovery import refresh_regional_discovery_command
    application.cli.add_command(refresh_regional_discovery_command)
    application.cli.add_command(operations_check)
    return application


@lru_cache(maxsize=1)
def _default_app():
    return create_app()


def __getattr__(name):
    if name == "app":
        return _default_app()
    raise AttributeError(name)


if __name__ == "__main__":
    application = create_app()
    application.run(host="0.0.0.0", port=5000, debug=not application.config["IS_PRODUCTION"])
