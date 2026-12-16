from flask import Blueprint

from .admin import mobile_backfill_entities, mobile_prewarm, mobile_refresh_artist_releases
from .entities import (
    mobile_artist_highlights,
    mobile_artist_releases,
    mobile_catalog_cards,
    mobile_entity,
)
from .home import mobile_home
from .profile import mobile_premium_insights, mobile_profile_me

bp = Blueprint("mobile", __name__)

bp.add_url_rule("/mobile/home", view_func=mobile_home, methods=["GET"])
bp.add_url_rule("/mobile/catalog/cards", view_func=mobile_catalog_cards, methods=["POST"])
bp.add_url_rule("/mobile/profile/me", view_func=mobile_profile_me, methods=["GET"])
bp.add_url_rule("/mobile/entity/<entity_type>/<entity_id>", view_func=mobile_entity, methods=["GET"])
bp.add_url_rule("/mobile/entity/artist/<artist_id>/highlights", view_func=mobile_artist_highlights, methods=["GET"])
bp.add_url_rule("/mobile/entity/artist/<artist_id>/releases", view_func=mobile_artist_releases, methods=["GET"])
bp.add_url_rule("/mobile/premium/insights", view_func=mobile_premium_insights, methods=["GET"])
bp.add_url_rule("/mobile/admin/backfill-entities", view_func=mobile_backfill_entities, methods=["POST"])
bp.add_url_rule("/mobile/admin/refresh-artist-releases", view_func=mobile_refresh_artist_releases, methods=["POST"])
bp.add_url_rule("/mobile/admin/prewarm", view_func=mobile_prewarm, methods=["POST"])
