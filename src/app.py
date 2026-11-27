from flask import Blueprint, Flask, current_app, request, jsonify, redirect, g
from werkzeug.local import LocalProxy
from functools import lru_cache
from werkzeug.security import generate_password_hash, check_password_hash
from datetime import datetime, timezone, timedelta
from flask_jwt_extended import JWTManager, create_access_token, get_jwt, get_jwt_identity, jwt_required
from marshmallow import Schema, fields, ValidationError
from dotenv import load_dotenv
from redis.exceptions import RedisError
from urllib.parse import urlencode
from collections import Counter
import uuid
import hashlib
import hmac
import secrets

load_dotenv()

from .spotify_integration import create_spotify_oauth, get_spotify_redirect_uri, get_valid_spotify_token
from .repositories.factory import create_repositories
from .utils.api import json_error, internal_error, get_json_body, get_string_field, get_int_arg, rate_limit
from .utils.perf import now_ms, elapsed_ms, log_perf
from .utils.cache import create_cache, invalidate_user_session_caches
from .utils.session import get_session_user
from .serializers import serialize_current_user, serialize_public_profile
from .security import encrypt_token
from flask_cors import CORS
import spotipy
import requests
import os
import logging

try:
    import sentry_sdk
    from sentry_sdk.integrations.flask import FlaskIntegration
except ImportError:  # pragma: no cover - optional in local dev
    sentry_sdk = None
    FlaskIntegration = None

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
    return create_access_token(identity=str(user_id), expires_delta=timedelta(days=7))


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


def parse_timestamp(value):
    if not value:
        return None
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    return None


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
    return cache.get(f"jwt:blocklist:{jti}") is not None


def assign_request_id():
    g.request_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    g.request_started_at = now_ms()
    g.supabase_calls = 0
    g.supabase_duration_ms = 0.0


def add_request_id_header(response):
    response.headers["X-Request-ID"] = getattr(g, "request_id", "")
    duration = elapsed_ms(getattr(g, "request_started_at", now_ms()))
    if getattr(g, "supabase_calls", 0):
        log_perf("supabase_http", request_id=g.request_id, path=request.path,
                 calls=g.supabase_calls, duration_ms=round(g.supabase_duration_ms, 1))
    if request.path.startswith(("/mobile", "/search", "/notifications", "/social")):
        log_perf("http_request", duration_ms=duration, method=request.method, path=request.path, status=response.status_code)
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


# Registrar blueprints
from .blueprints import activity, billing, comments, favorites, mobile, notifications, ratings, reviews, search, social, spotify_data, spotify_link, videos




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
    dependencies = {"database": "ok", "redis": "not_configured"}
    try:
        users_repository.client.select("app_users", limit=1, columns="id")
    except Exception:
        logger.exception("Database readiness check failed")
        dependencies["database"] = "unavailable"

    if current_app.config["REDIS_URL"] or current_app.config["IS_PRODUCTION"]:
        try:
            cache = current_app.extensions["cache"]
            if not hasattr(cache, "client") or not cache.client.ping():
                raise RuntimeError("Distributed cache is unavailable")
            dependencies["redis"] = "ok"
        except Exception:
            logger.exception("Redis readiness check failed")
            dependencies["redis"] = "unavailable"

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

        invalidate_user_cache(user["email"], user["_id"])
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

BUCKET_PROFILE_PICTURES = os.getenv("SUPABASE_BUCKET_PROFILE_PICTURES", "profile-pictures")


@core.route('/update_profile_picture', methods=['POST'])
@jwt_required()
@rate_limit(20)
def update_profile_picture():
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
                BUCKET_PROFILE_PICTURES,
                filename,
                file_bytes,
                content_type=CONTENT_TYPE_MAP.get(extension, "application/octet-stream"),
            )
            public_url = supabase.public_storage_url(BUCKET_PROFILE_PICTURES, filename)
        except Exception:
            logger.exception("Error al subir imagen a Supabase Storage")
            return internal_error("Error al subir la imagen.")

        user = users_repository.find_by_identity(user_identity)
        if user:
            old_picture_url = user.get('profile_picture')
            if old_picture_url and BUCKET_PROFILE_PICTURES in old_picture_url:
                try:
                    # Extract path after bucket name from public URL
                    # URL format: .../storage/v1/object/public/{bucket}/{path}
                    old_path = old_picture_url.split(f"/public/{BUCKET_PROFILE_PICTURES}/", 1)[-1]
                    if old_path and old_path != old_picture_url:
                        supabase.delete_storage(BUCKET_PROFILE_PICTURES, old_path)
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
    user_identity = get_jwt_identity()
    user = users_repository.find_by_identity(user_identity)
    if not user:
        return jsonify({'message': 'Usuario no encontrado'}), 404

    user_id = user.get("_id") or user.get("id")
    users_repository.update_by_id(
        user_id,
        {'$set': {
            'spotify_access_token': None,
            'spotify_refresh_token': None,
            'spotify_token_expires_at': None,
        }}
    )
    updated_user = users_repository.find_by_id(user_id) or user
    return jsonify({'message': 'Spotify desvinculado.', 'user': serialize_current_user(updated_user)}), 200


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

        discovered_users = users_repository.discover_profiles(limit=100)
        favorites_by_user_id = favorites_repository.list_for_users([user.get("_id") or user.get("id") for user in discovered_users])
        candidates = []
        for user in discovered_users:
            candidate_id = str(user.get("_id") or user.get("id"))
            if candidate_id in excluded_ids:
                continue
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

        suggestions = [profile for _, profile in sorted(candidates, key=lambda item: item[0], reverse=True)[:limit]]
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
        cache_key = f"profile_details:{profile_id}"
        cached = current_app.extensions["cache"].get(cache_key)
        if cached is not None:
            return jsonify(cached), 200

        user = users_repository.find_by_id(profile_id)
        if not user:
            return jsonify({"message": "Perfil no encontrado"}), 404

        profile_data = serialize_public_profile(user, include_favorites=True)
        profile_data["favorites"] = get_user_favorites(user)
        profile_data["comments_enabled"] = True
        profile_data["counts"] = {
            "favorites": len(profile_data["favorites"]),
            "followers": len(user.get("followers", []) or []),
            "following": len(user.get("following", []) or []),
        }
        current_app.extensions["cache"].set(cache_key, profile_data, ttl=120)
        return jsonify(profile_data), 200
    except Exception:
        logger.exception("Error al cargar perfil")
        return internal_error("Error al cargar el perfil.")


@core.route('/public_profile/<username>', methods=['GET'])
@rate_limit(60)
def public_profile(username):
    username = (username or '').strip()
    if not username:
        return jsonify({"message": "Se requiere username"}), 400

    try:
        user = users_repository.find_by_username(username)
        if not user:
            return jsonify({"message": "Perfil no encontrado"}), 404

        favorites = get_user_favorites(user)
        profile_data = serialize_public_profile(user)
        profile_data["favorites"] = favorites[:24]
        profile_data["counts"] = {
            "favorites": len(favorites),
            "followers": len(user.get("followers", []) or []),
            "following": len(user.get("following", []) or []),
        }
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
        current_user = users_repository.find_by_identity(get_jwt_identity())
        target_user = users_repository.find_by_id(profile_id)
        if not current_user or not target_user:
            return jsonify({"message": "Perfil no encontrado"}), 404

        current_favorites = get_user_favorites(current_user)
        target_favorites = get_user_favorites(target_user)

        current_by_key = {favorite_key(item): item for item in current_favorites if item.get("entityId")}
        target_by_key = {favorite_key(item): item for item in target_favorites if item.get("entityId")}
        shared_keys = set(current_by_key.keys()) & set(target_by_key.keys())
        union_count = len(set(current_by_key.keys()) | set(target_by_key.keys()))

        current_artists = Counter()
        target_artists = Counter()
        for bucket, favorites in ((current_artists, current_favorites), (target_artists, target_favorites)):
            for item in favorites:
                if item.get("entityType") == "artist" and item.get("name"):
                    bucket[item["name"]] += 2
                if item.get("artist"):
                    for artist in [part.strip() for part in item["artist"].split(",") if part.strip()]:
                        bucket[artist] += 1

        shared_artist_names = set(current_artists.keys()) & set(target_artists.keys())
        shared_artist_weight = sum(min(current_artists[name], target_artists[name]) for name in shared_artist_names)
        artist_pool = sum((current_artists | target_artists).values()) or 1
        item_score = (len(shared_keys) / union_count) if union_count else 0
        artist_score = shared_artist_weight / artist_pool
        # Ratings similarity
        current_ratings = repositories.ratings.client.select("ratings", user_id=str(current_user["_id"]), limit=1000)
        target_ratings = repositories.ratings.client.select("ratings", user_id=str(target_user["_id"]), limit=1000)

        def normalize_rating(row):
            return {
                "entityType": row.get("entity_type") or row.get("entityType"),
                "entityId": row.get("entity_id") or row.get("entityId"),
                "rating": float(row.get("rating") or 0),
                "name": row.get("name"),
                "image": row.get("image"),
                "artist": row.get("artist"),
            }

        current_ratings_norm = [normalize_rating(r) for r in current_ratings]
        target_ratings_norm = [normalize_rating(r) for r in target_ratings]

        current_rating_by_key = {f"{r['entityType']}:{r['entityId']}": r for r in current_ratings_norm if r.get("entityId")}
        target_rating_by_key = {f"{r['entityType']}:{r['entityId']}": r for r in target_ratings_norm if r.get("entityId")}
        shared_rating_keys = set(current_rating_by_key.keys()) & set(target_rating_by_key.keys())

        rating_similarity = 0
        closest_ratings = []
        if shared_rating_keys:
            diffs = []
            for key in shared_rating_keys:
                cr = current_rating_by_key[key]
                tr = target_rating_by_key[key]
                diff = abs(cr["rating"] - tr["rating"])
                diffs.append(diff)
                closest_ratings.append({
                    "entityType": cr["entityType"],
                    "entityId": cr["entityId"],
                    "name": cr.get("name") or tr.get("name"),
                    "image": cr.get("image") or tr.get("image"),
                    "artist": cr.get("artist") or tr.get("artist"),
                    "yourRating": cr["rating"],
                    "theirRating": tr["rating"],
                    "diff": diff,
                })
            avg_diff = sum(diffs) / len(diffs)
            # max possible diff is 9 (1 vs 10), normalize to 0-1 where 0 diff = 1.0
            rating_similarity = max(0, 1 - (avg_diff / 9))
            closest_ratings = sorted(closest_ratings, key=lambda x: x["diff"])[:5]

        # Weighted score: 55% favorites, 25% artists, 20% ratings
        score = round((item_score * 0.55 + artist_score * 0.25 + rating_similarity * 0.20) * 100)
        if str(current_user["_id"]) == str(target_user["_id"]):
            score = 100

        def get_taste_label(s):
            if s >= 80:
                return "Soulmate"
            if s >= 60:
                return "Strong match"
            if s >= 40:
                return "Some overlap"
            if s >= 20:
                return "Different lanes"
            return "Polar opposites"

        shared_items = [target_by_key[key] for key in list(shared_keys)[:8]]
        top_shared_artists = sorted(
            [{"name": name, "count": min(current_artists[name], target_artists[name])} for name in shared_artist_names],
            key=lambda item: (-item["count"], item["name"]),
        )[:5]

        return jsonify({
            "score": score,
            "sharedCount": len(shared_keys),
            "totalCompared": union_count,
            "sharedItems": shared_items,
            "topSharedArtists": top_shared_artists,
            "tasteLabel": get_taste_label(score),
            "sharedRatingsCount": len(shared_rating_keys),
            "closestRatings": closest_ratings[:5],
        }), 200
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

    cache_key = f"charts:top_rated:{entity_type}:{limit}"
    cached = current_app.extensions["cache"].get(cache_key)
    if cached is not None:
        return jsonify({"entityType": entity_type, "items": cached}), 200

    try:
        top_items = ratings_repository.top_rated(entity_type, limit)
        entity_ids = [item["_id"] for item in top_items]

        # Enriquecer con metadata de Spotify si hay token disponible
        metadata = {}
        current_user = get_jwt_identity()
        access_token = get_valid_spotify_token(current_user, users_repository)
        if access_token and entity_ids:
            try:
                sp = spotipy.Spotify(auth=access_token, requests_timeout=15)
                if entity_type == 'song':
                    tracks = sp.tracks(entity_ids).get('tracks', [])
                    for track in tracks:
                        if track:
                            metadata[track['id']] = {
                                'name': track['name'],
                                'image': track['album']['images'][0]['url'] if track['album']['images'] else None,
                                'artist': ', '.join(a['name'] for a in track['artists']),
                            }
                elif entity_type == 'album':
                    albums = sp.albums(entity_ids).get('albums', [])
                    for album in albums:
                        if album:
                            metadata[album['id']] = {
                                'name': album['name'],
                                'image': album['images'][0]['url'] if album['images'] else None,
                                'artist': ', '.join(a['name'] for a in album['artists']),
                            }
                elif entity_type == 'artist':
                    artists = sp.artists(entity_ids).get('artists', [])
                    for artist in artists:
                        if artist:
                            metadata[artist['id']] = {
                                'name': artist['name'],
                                'image': artist['images'][0]['url'] if artist['images'] else None,
                            }
            except Exception:
                logger.exception("Error al enriquecer charts con Spotify")

        results = []
        for item in top_items:
            meta = metadata.get(item["_id"], {})
            results.append({
                "entityId": item["_id"],
                "averageRating": round(item["averageRating"], 2) if item["averageRating"] else 0,
                "ratingCount": item["ratingCount"],
                "name": meta.get("name") or item.get("name") or item["_id"],
                "image": meta.get("image") or item.get("image"),
                "artist": meta.get("artist") or item.get("artist"),
            })

        current_app.extensions["cache"].set(cache_key, results, ttl=600)
        return jsonify({"entityType": entity_type, "items": results}), 200

    except Exception:
        logger.exception("Error al obtener charts")
        return internal_error("Error al obtener los charts.")


@core.route('/wrapped/monthly', methods=['GET'])
@jwt_required()
@rate_limit(30)
def monthly_wrapped():
    current_user = get_session_user(repositories)
    if not current_user:
        return jsonify({"message": "Usuario no encontrado."}), 404

    month_param = request.args.get("month")
    now = datetime.now(timezone.utc)
    try:
        if month_param:
            target_date = datetime.strptime(month_param, "%Y-%m")
            target_year = target_date.year
            target_month = target_date.month
        else:
            target_year = now.year
            target_month = now.month
    except ValueError:
        return json_error("Formato de mes inválido. Usa YYYY-MM.", 400, code="invalid_month")

    user_id = str(current_user["_id"])
    cache_key = f"wrapped:monthly:{user_id}:{target_year:04d}-{target_month:02d}"
    cached = current_app.extensions["cache"].get(cache_key)
    if cached is not None:
        return jsonify(cached), 200

    def is_target_month(value):
        ts = parse_timestamp(value)
        if not ts:
            return False
        return ts.year == target_year and ts.month == target_month

    def normalize_rating(row):
        return {
            "entityType": row.get("entity_type") or row.get("entityType"),
            "entityId": row.get("entity_id") or row.get("entityId"),
            "rating": row.get("rating") or 0,
            "name": row.get("name"),
            "image": row.get("image"),
            "artist": row.get("artist"),
            "timestamp": row.get("created_at") or row.get("timestamp"),
        }

    def normalize_favorite(row):
        return {
            "entityType": row.get("entity_type") or row.get("entityType"),
            "entityId": row.get("entity_id") or row.get("entityId"),
            "name": row.get("name"),
            "image": row.get("image"),
            "artist": row.get("artist"),
            "timestamp": row.get("created_at") or row.get("timestamp"),
        }

    try:
        rating_rows = repositories.ratings.client.select(
            "ratings",
            user_id=user_id,
            limit=1000,
            order="created_at.desc",
        )
        favorite_rows = repositories.favorites.client.select(
            "favorites",
            user_id=user_id,
            limit=1000,
            order="created_at.desc",
        )

        monthly_ratings = [normalize_rating(row) for row in rating_rows if is_target_month(row.get("created_at") or row.get("timestamp"))]
        all_favorites = [normalize_favorite(row) for row in favorite_rows]
        monthly_favorites = [fav for fav in all_favorites if is_target_month(fav.get("timestamp"))]

        rating_values = [float(item["rating"] or 0) for item in monthly_ratings]
        type_counts = Counter(item["entityType"] for item in monthly_ratings if item.get("entityType"))
        favorite_type_counts = Counter(item["entityType"] for item in all_favorites if item.get("entityType"))

        artist_counter = Counter()
        for item in monthly_ratings + all_favorites:
            if item.get("entityType") == "artist" and item.get("name"):
                artist_counter[item["name"]] += 1
            if item.get("artist"):
                for artist in [part.strip() for part in item["artist"].split(",") if part.strip()]:
                    artist_counter[artist] += 1

        top_rated = sorted(
            monthly_ratings,
            key=lambda item: (item.get("rating") or 0, str(item.get("timestamp") or "")),
            reverse=True,
        )[:5]

        # Compare with previous month
        prev_date = datetime(target_year, target_month, 1) - timedelta(days=1)
        prev_year = prev_date.year
        prev_month = prev_date.month

        def is_prev_month(value):
            ts = parse_timestamp(value)
            if not ts:
                return False
            return ts.year == prev_year and ts.month == prev_month

        prev_monthly_ratings = [normalize_rating(row) for row in rating_rows if is_prev_month(row.get("created_at") or row.get("timestamp"))]
        prev_monthly_favorites = [fav for fav in all_favorites if is_prev_month(fav.get("timestamp"))]
        prev_rating_values = [float(item["rating"] or 0) for item in prev_monthly_ratings]
        prev_type_counts = Counter(item["entityType"] for item in prev_monthly_ratings if item.get("entityType"))

        def delta(current, previous):
            return current - previous

        comparison = {
            "previousMonth": f"{prev_year:04d}-{prev_month:02d}",
            "hasPrevious": len(prev_monthly_ratings) > 0 or len(prev_monthly_favorites) > 0,
            "ratingsDelta": delta(len(monthly_ratings), len(prev_monthly_ratings)),
            "averageRatingDelta": round(
                (sum(rating_values) / len(rating_values) if rating_values else 0)
                - (sum(prev_rating_values) / len(prev_rating_values) if prev_rating_values else 0),
                2,
            ),
            "newFavoritesDelta": delta(len(monthly_favorites), len(prev_monthly_favorites)),
            "dominantTypeChanged": (
                type_counts.most_common(1)[0][0] if type_counts else None
            ) != (
                prev_type_counts.most_common(1)[0][0] if prev_type_counts else None
            ),
        }

        wrapped = {
            "month": f"{target_year:04d}-{target_month:02d}",
            "summary": {
                "ratingsCount": len(monthly_ratings),
                "averageRating": round(sum(rating_values) / len(rating_values), 2) if rating_values else 0,
                "favoritesCount": len(all_favorites),
                "newFavoritesCount": len(monthly_favorites),
                "topEntityType": type_counts.most_common(1)[0][0] if type_counts else None,
            },
            "comparison": comparison,
            "ratingsByType": dict(type_counts),
            "favoritesByType": dict(favorite_type_counts),
            "topArtists": [{"name": name, "count": count} for name, count in artist_counter.most_common(5)],
            "topRated": top_rated,
            "recentFavorites": monthly_favorites[:5],
        }

        current_app.extensions["cache"].set(cache_key, wrapped, ttl=300)
        return jsonify(wrapped), 200
    except Exception:
        logger.exception("Error al obtener monthly wrapped")
        return internal_error("Error al obtener tu resumen mensual.")


@core.route('/badges', methods=['GET'])
@jwt_required()
@rate_limit(30)
def user_badges():
    current_user = get_session_user(repositories)
    if not current_user:
        return jsonify({"message": "Usuario no encontrado."}), 404

    user_id = str(current_user["_id"])
    cache_key = f"badges:{user_id}"
    cached = current_app.extensions["cache"].get(cache_key)
    if cached is not None:
        return jsonify({"badges": cached}), 200

    try:
        rating_rows = repositories.ratings.client.select("ratings", user_id=user_id, limit=1000)
        favorite_rows = repositories.favorites.client.select("favorites", user_id=user_id, limit=1000)

        def normalize_rating(row):
            return {
                "rating": float(row.get("rating") or 0),
                "entityType": row.get("entity_type") or row.get("entityType"),
                "artist": row.get("artist"),
                "timestamp": parse_timestamp(row.get("created_at") or row.get("timestamp")),
            }

        ratings = [normalize_rating(r) for r in rating_rows]
        favorites = favorite_rows
        following = current_user.get("following", []) or []

        album_ratings = [r for r in ratings if r.get("entityType") == "album"]
        song_ratings = [r for r in ratings if r.get("entityType") == "song"]
        rating_values = [r["rating"] for r in ratings if r["rating"]]
        avg_rating = sum(rating_values) / len(rating_values) if rating_values else 0

        unique_artists = set()
        for r in ratings:
            if r.get("artist"):
                for a in [part.strip() for part in r["artist"].split(",") if part.strip()]:
                    unique_artists.add(a)

        night_ratings = [r for r in ratings if r.get("timestamp") and 0 <= r["timestamp"].hour < 5]

        months_with_activity = set()
        for r in ratings:
            if r.get("timestamp"):
                months_with_activity.add((r["timestamp"].year, r["timestamp"].month))

        user_created = parse_timestamp(current_user.get("created_at"))
        account_age_days = (datetime.now(timezone.utc) - user_created).days if user_created else 0
        latest_import = repositories.spotify_import_batches.latest_completed_for_user(user_id)
        import_summary = (latest_import or {}).get("summary") or {}
        imported_plays = int(import_summary.get("processedPlays") or 0)
        imported_hours = float(import_summary.get("totalHours") or 0)
        imported_years = import_summary.get("topYears") or []
        active_import_years = int(import_summary.get("activeYears") or len(imported_years) or 0)
        top_imported_year_hours = max([float(year.get("hours") or 0) for year in imported_years] or [0])

        badges = []

        def add_badge(bid, name, description, icon, rarity, condition):
            if condition:
                badges.append({"id": bid, "name": name, "description": description, "icon": icon, "unlocked": True, "rarity": rarity})

        add_badge("album_hunter", "Album Hunter", "Rated 10+ albums", "headphones", "common", len(album_ratings) >= 10)
        add_badge("song_critic", "Song Critic", "Rated 20+ songs", "music", "common", len(song_ratings) >= 20)
        add_badge("explorer", "Explorer", "Discovered 20+ unique artists", "globe", "common", len(unique_artists) >= 20)
        add_badge("collector", "Collector", "Saved 20+ favorites", "heart", "common", len(favorites) >= 20)
        add_badge("night_owl", "Night Owl", "Rated music after midnight", "moon-o", "uncommon", len(night_ratings) >= 5)
        add_badge("harsh_critic", "Harsh Critic", "Average rating below 4.0", "frown-o", "rare", avg_rating > 0 and avg_rating < 4.0 and len(rating_values) >= 10)
        add_badge("generous_rater", "Generous Rater", "Average rating above 8.5", "smile-o", "rare", avg_rating > 8.5 and len(rating_values) >= 10)
        add_badge("social_butterfly", "Social Butterfly", "Following 10+ users", "users", "common", len(following) >= 10)
        add_badge("consistent", "Consistent", "Active in 3+ different months", "calendar", "uncommon", len(months_with_activity) >= 3)
        add_badge("veteran", "Veteran", "6+ months on SongBox", "star", "epic", account_age_days >= 180)
        add_badge("deep_diver", "Deep Diver", "Rated 50+ albums", "folder-open", "rare", len(album_ratings) >= 50)
        add_badge("track_archivist", "Track Archivist", "Rated 100+ songs", "list-ol", "rare", len(song_ratings) >= 100)
        add_badge("taste_nomad", "Taste Nomad", "Discovered 75+ unique artists", "map-o", "rare", len(unique_artists) >= 75)
        add_badge("circle_maker", "Circle Maker", "Following 25+ listeners", "group", "rare", len(following) >= 25)
        add_badge("canon_builder", "Canon Builder", "Saved 100+ favorites", "bookmark", "epic", len(favorites) >= 100)
        add_badge("midnight_curator", "Midnight Curator", "Rated 25+ tracks after midnight", "moon-o", "epic", len(night_ratings) >= 25)
        add_badge("golden_ear", "Golden Ear", "Average rating above 8.7 across 30+ ratings", "diamond", "epic", avg_rating > 8.7 and len(rating_values) >= 30)
        add_badge("hard_to_please", "Hard To Please", "Average rating below 4.0 across 30+ ratings", "bolt", "epic", avg_rating > 0 and avg_rating < 4.0 and len(rating_values) >= 30)
        add_badge("seasoned_listener", "Seasoned Listener", "Active in 6+ different months", "calendar-check-o", "epic", len(months_with_activity) >= 6)
        add_badge("founding_listener", "Founding Listener", "1+ year on SongBox", "flag", "epic", account_age_days >= 365)
        add_badge("archive_keeper", "Archive Keeper", "Imported Spotify listening history", "archive", "epic", bool(latest_import))
        add_badge("era_mapper", "Era Mapper", "Spotify archive spans 5+ strong listening years", "line-chart", "epic", active_import_years >= 5)
        add_badge("the_archivist", "The Archivist", "Imported 5,000+ Spotify plays", "database", "legendary", imported_plays >= 5000)
        add_badge("time_capsule", "Time Capsule", "Spotify archive contains 1,000+ listening hours", "clock-o", "legendary", imported_hours >= 1000)
        add_badge("single_year_saga", "Single-Year Saga", "One archive year has 250+ listening hours", "trophy", "legendary", top_imported_year_hours >= 250)
        add_badge("taste_oracle", "Taste Oracle", "200+ ratings, 100+ favorites, and 6 active months", "magic", "legendary", len(rating_values) >= 200 and len(favorites) >= 100 and len(months_with_activity) >= 6)

        current_app.extensions["cache"].set(cache_key, badges, ttl=300)
        return jsonify({"badges": badges}), 200
    except Exception:
        logger.exception("Error al obtener badges")
        return internal_error("Error al obtener tus badges.")


def create_app(config=None, *, repos=None, cache=None):
    """Create a Flask instance with its own configuration, repositories and cache."""
    from .config import Config

    application = Flask(__name__)
    application.config.from_object(Config)
    if config is not None:
        application.config.update(config)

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
    application.after_request(add_request_id_header)
    application.register_error_handler(ValidationError, handle_validation_error)
    application.register_error_handler(404, handle_not_found)
    application.register_error_handler(RedisError, handle_cache_unavailable)
    application.register_error_handler(500, handle_unexpected_error)

    if application.config["CREATE_DB_INDEXES"]:
        repos.ratings.ensure_indexes()
        repos.reviews.ensure_indexes()
        repos.music_signals.ensure_indexes()

    for blueprint in (
        activity.bp, billing.bp, comments.bp, favorites.bp, mobile.bp, notifications.bp,
        ratings.bp, reviews.bp, search.bp, social.bp, spotify_data.bp, spotify_link.bp, videos.bp, core,
    ):
        application.register_blueprint(blueprint)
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
