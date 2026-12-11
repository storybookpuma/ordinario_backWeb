from unittest import TestCase
from unittest.mock import MagicMock, patch

from src.app import create_app, create_session_token
from src.blueprints.mobile import home
from src.services.regional_discovery import _snapshot_key
from src.services.spotify_home import fetch_spotify_home
from src.utils.cache import TimedCache
from src.utils.catalog_market import get_catalog_market


class HomeCatalogMarketTests(TestCase):
    def test_per_viewer_cache_does_not_reuse_another_market(self):
        repos = MagicMock()
        repos.users.find_session_by_identity.return_value = {"_id": "viewer"}
        app = create_app({"TESTING": True, "REDIS_URL": None}, repos=repos, cache=TimedCache())
        with app.app_context():
            authorization = {"Authorization": "Bearer " + create_session_token("viewer")}
        c = app.test_client()
        def get(market=None):
            headers = dict(authorization)
            if market is not None:
                headers["X-Catalog-Market"] = market
            response = c.get("/mobile/home", headers=headers)
            self.assertEqual(response.status_code, 200)
            self.assertNotIn("_catalogMarket", response.json)
            return response.json["fixture"]
        with patch.object(home, "build_mobile_home", side_effect=lambda *_: ({"fixture": get_catalog_market()}, 60)) as build:
            self.assertEqual([get(), get(" mx "), get("JP"), get("JP"), get("ZZ")], ["MX", "MX", "JP", "JP", "MX"])
            self.assertEqual(build.call_count, 2)

    def test_switching_back_to_mexico_reads_its_current_selection_from_the_shared_cache(self):
        repos = MagicMock()
        repos.users.find_session_by_identity.return_value = {"_id": "viewer"}
        cache = TimedCache()
        app = create_app({"TESTING": True, "REDIS_URL": None}, repos=repos, cache=cache)
        with app.app_context():
            authorization = "Bearer " + create_session_token("viewer")
        client = app.test_client()

        def get(market):
            response = client.get("/mobile/home", headers={
                "Authorization": authorization, "X-Catalog-Market": market,
            })
            self.assertEqual(response.status_code, 200)
            return response.json

        def selection(market):
            return {
                "recent": [{"id": f"{market}-album", "name": "Álbum editorial"}],
                "artists": [{"id": f"{market}-artist", "name": "Artista editorial"}],
            }

        fixture = {
            "artistSource": "market_releases", "albums": [{"id": "from-general-catalog"}],
            "artists": [], "moreAlbums": [], "moreArtists": [],
        }
        cache.set(_snapshot_key("ES"), selection("ES"))
        with patch.object(home, "build_mobile_home", return_value=(fixture, 60)) as build:
            self.assertEqual(get("ES")["albums"][0]["id"], "ES-album")
            self.assertEqual(get("MX")["albumSource"], "editorial_unavailable")
            cache.set(_snapshot_key("MX"), selection("MX"))
            self.assertEqual(get("ES")["artists"][0]["id"], "ES-artist")
            mexico = get("MX")
            self.assertEqual(mexico["albums"][0]["id"], "MX-album")
            self.assertEqual(mexico["artists"][0]["id"], "MX-artist")
            self.assertEqual(build.call_count, 2)

    def test_shared_app_cache_separates_markets(self):
        cache = TimedCache()
        with patch("src.services.spotify_home.spotipy.Spotify") as spotify:
            client = spotify.return_value
            client.search.side_effect = lambda **kw: {"albums": {"items": [{"id": kw["market"]}]}}
            def releases(market):
                return home._shared_app_home(
                    cache, lambda: fetch_spotify_home("test-token", signed_in=False, market=market), market=market,
                )["albums"][0]["id"]
            self.assertEqual([releases("MX"), releases("JP"), releases("MX"), releases("JP")], ["MX", "JP", "MX", "JP"])
            self.assertEqual([event.kwargs["market"] for event in client.search.call_args_list], ["MX", "JP"])
