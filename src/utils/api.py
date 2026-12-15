import threading
import time
from functools import wraps

from flask import current_app, g, jsonify, request
from flask_jwt_extended import get_jwt_identity
from marshmallow import ValidationError

VALID_ENTITY_TYPES = {"profile", "song", "album", "artist"}
RATE_LIMIT_WINDOW_SECONDS = 60
_RATE_LIMIT_BUCKETS = {}
_RATE_LIMIT_LOCK = threading.Lock()
_RATE_LIMIT_MAX_KEYS = 10000


def json_error(message, status_code=400, *, code=None, errors=None, **details):
    payload = {
        "message": message,
        "request_id": getattr(g, "request_id", None),
    }
    if code:
        payload["code"] = code
    if errors is not None:
        payload["errors"] = errors
    payload.update(details)
    return jsonify(payload), status_code


def retry_error(message, code, seconds, status=503):
    response, status = json_error(message, status, code=code)
    response.headers["Retry-After"] = str(max(1, int(seconds)))
    return response, status


def internal_error(message="Error interno del servidor."):
    return json_error(message, 500, code="internal_error")


def get_json_body():
    data = request.get_json(silent=True)
    return data if isinstance(data, dict) else {}


def get_string_field(data, field, *, required=True, max_length=None):
    value = data.get(field, "")
    if not isinstance(value, str):
        raise ValidationError({field: ["Debe ser texto."]})

    value = value.strip()
    if required and not value:
        raise ValidationError({field: ["Este campo es obligatorio."]})
    if max_length and len(value) > max_length:
        raise ValidationError({field: [f"Debe tener máximo {max_length} caracteres."]})
    return value


def get_int_arg(name, default, *, minimum=0, maximum=None):
    raw_value = request.args.get(name, default)
    try:
        value = int(raw_value)
    except (TypeError, ValueError) as exc:
        raise ValidationError({name: ["Debe ser un número entero."]}) from exc

    if value < minimum:
        raise ValidationError({name: [f"Debe ser mayor o igual a {minimum}."]})
    if maximum is not None and value > maximum:
        return maximum
    return value


def validate_entity_type(entity_type):
    if entity_type not in VALID_ENTITY_TYPES:
        raise ValidationError({"entity_type": [f"Debe ser uno de {sorted(VALID_ENTITY_TYPES)}."]})


def rate_limit(limit, window_seconds=RATE_LIMIT_WINDOW_SECONDS):
    def decorator(fn):
        @wraps(fn)
        def wrapper(*args, **kwargs):
            try:
                identity = get_jwt_identity()
            except Exception:
                identity = None
            identifier = str(identity) if identity else request.headers.get("X-Forwarded-For", request.remote_addr or "unknown").split(",")[0].strip()
            cache_key = f"rate_limit:{fn.__name__}:{identifier}"
            cache = current_app.extensions.get("cache") if current_app else None
            if cache and hasattr(cache, "increment"):
                try:
                    count = cache.increment(cache_key, ttl=window_seconds)
                except Exception:
                    if current_app.config.get("IS_PRODUCTION"):
                        current_app.logger.exception("Distributed rate limit unavailable")
                        return json_error("Servicio temporalmente no disponible.", 503, code="rate_limit_unavailable")
                    current_app.logger.warning("Distributed rate limit unavailable; falling back to local bucket", exc_info=True)
                else:
                    if count > limit:
                        remaining = cache.ttl(cache_key) if hasattr(cache, "ttl") else window_seconds
                        return retry_error("Demasiadas solicitudes. Intenta de nuevo en unos segundos.", "rate_limited", remaining, 429)
                    return fn(*args, **kwargs)

            if current_app.config.get("IS_PRODUCTION"):
                return json_error("Servicio temporalmente no disponible.", 503, code="rate_limit_unavailable")

            key = (fn.__name__, identifier)
            now = time.time()
            with _RATE_LIMIT_LOCK:
                if len(_RATE_LIMIT_BUCKETS) > _RATE_LIMIT_MAX_KEYS:
                    expired = [k for k, ts in _RATE_LIMIT_BUCKETS.items() if not ts or now - ts[-1] >= window_seconds]
                    for k in expired:
                        _RATE_LIMIT_BUCKETS.pop(k, None)
                bucket = [ts for ts in _RATE_LIMIT_BUCKETS.get(key, []) if now - ts < window_seconds]

                if len(bucket) >= limit:
                    _RATE_LIMIT_BUCKETS[key] = bucket
                    remaining = window_seconds - int(now - bucket[0])
                    return retry_error("Demasiadas solicitudes. Intenta de nuevo en unos segundos.", "rate_limited", remaining, 429)

                bucket.append(now)
                _RATE_LIMIT_BUCKETS[key] = bucket
            return fn(*args, **kwargs)
        return wrapper
    return decorator
