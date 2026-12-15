import logging

from flask import Blueprint, jsonify, request
from flask_jwt_extended import get_jwt_identity, jwt_required

from ..services.catalog_limits import remaining_pause
from ..services.search import (
    CatalogSearchUnavailable,
    normalize_search_query,
    search_catalog,
    search_profiles,
)
from ..utils.api import get_int_arg, internal_error, json_error, rate_limit, retry_error
from ..utils.catalog_market import get_catalog_market
from ..utils.session import get_basic_user, get_cache, get_repositories, get_session_user

bp = Blueprint("search", __name__)
logger = logging.getLogger(__name__)


def search_response(payload):
    response = jsonify(payload)
    response.cache_control.private = True
    response.cache_control.no_store = True
    return response


@bp.route('/search', methods=['GET'])
@jwt_required()
@rate_limit(120)
def unified_search():
    search_type = request.args.get('type', '').strip().lower()
    query = normalize_search_query(request.args.get('q', ''))
    limit = get_int_arg('limit', 10, minimum=1, maximum=25)
    offset = get_int_arg('offset', 0, minimum=0)
    if search_type not in ('song', 'album', 'artist', 'profile'):
        return json_error("Tipo de búsqueda inválido.", 400, code="invalid_search_type")
    if not query:
        return jsonify({"message": "Se requiere un parámetro de búsqueda (q)"}), 400
    if len(query) > 80:
        return json_error("La búsqueda es demasiado larga.", 400, code="invalid_query")

    try:
        repos = get_repositories()
        cache = get_cache()
        current_user = get_session_user(repos) if search_type == "profile" else get_basic_user(repos)
        if not current_user:
            return jsonify({"message": "Usuario no encontrado."}), 404

        market = get_catalog_market()
        if search_type == 'profile':
            results = search_profiles(repos.users, cache, query, limit, offset, current_user, market=market)
            payload = {"type": search_type, "results": results, "profiles": results, "source": "read_model"}
        else:
            payload = search_catalog(
                repos, cache, search_type, query, limit, offset,
                user_id=current_user["_id"], identity=get_jwt_identity(), market=market,
            )
        return search_response(payload)
    except CatalogSearchUnavailable:
        return retry_error("No pudimos consultar el catálogo. Inténtalo de nuevo.",
                           "catalog_unavailable", remaining_pause(cache) or 3)
    except Exception:
        logger.exception("Error al buscar")
        return internal_error("Error al buscar.")
