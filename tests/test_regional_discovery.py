from datetime import date, timedelta
from unittest import TestCase
from unittest.mock import Mock, patch

from requests import Timeout
from spotipy import SpotifyException

from src.blueprints.mobile.home import _apply_regional_discovery, build_mobile_home
from src.services import regional_discovery
from src.utils.cache import TimedCache


class DiscoveryCache(TimedCache):
    def acquire_build_lock(self, *_args, **_kwargs):
        return lambda: None


class RegionalDiscoveryTests(TestCase):
    def test_curated_artists_use_the_selected_market_and_deduplicate_editions(self):
        spotify = Mock()
        spotify.search.side_effect = [
            {"artists": {"items": [{"id": "lead", "name": "Artista A"}, {"id": "other", "name": "Similar A"}]}},
            {"artists": {"items": [{"id": "second", "name": "Artista B"}]}},
            {"artists": {"items": [{"id": "a1", "name": "Doble"}, {"id": "a2", "name": "Doble"}]}},
        ]

        def album(item_id, name, release, artist):
            return {"id": item_id, "name": name, "release_date": release,
                    "artists": [{"id": artist, "name": "Ficha"}], "images": [{"url": "https://example.invalid/art"}]}

        spotify.artist_albums.side_effect = [
            {"items": [
                album("copy", "Sencillo A", "2026-11-01", "lead"),
                album("first", "Sencillo A", "2026-12-08", "lead"),
                album("second-from-a", "Otro estreno", "2026-12-07", "lead"),
                album("other-artist", "No editorial", "2026-12-07", "other"),
            ]},
            {"items": [
                album("second", "Sencillo B", "2026-12-06", "second"),
                album("future", "Aún no publicado", "2027-01-01", "second"),
                album("old", "Una edición anterior", "2024-01-01", "second"),
            ]},
        ]
        result = regional_discovery.build_regional_discovery(
            spotify, "MX", ("Artista A", "Artista B", "Doble"), today=date(2026, 12, 9),
        )
        self.assertEqual([card["id"] for card in result["artists"]], ["lead", "second"])
        self.assertEqual([card["id"] for card in result["recent"]], ["first", "second", "second-from-a"])
        self.assertEqual([card["id"] for card in result["albums"]], ["first", "second", "second-from-a", "old"])
        self.assertEqual(spotify.search.call_count, 3)
        self.assertEqual(spotify.artist_albums.call_count, 2)
        self.assertTrue(all(call.kwargs["country"] == "MX" for call in spotify.artist_albums.call_args_list))

    def test_refresh_is_atomic_and_rate_limit_does_not_requery(self):
        cache = DiscoveryCache()
        previous = {"artists": [{"id": "mx"}], "recent": [], "albums": []}
        cache.set(regional_discovery._snapshot_key("MX"), previous)
        with (
            patch.object(regional_discovery, "get_spotify_app_token", return_value="fixture"),
            patch.object(regional_discovery, "build_regional_discovery") as build,
        ):
            build.side_effect = [Timeout(), SpotifyException(429, -1, "fixture", headers={"Retry-After": "30"})]
            self.assertEqual(regional_discovery.refresh_regional_discovery(cache, "MX")["status"], "unavailable")
            self.assertEqual(regional_discovery.refresh_regional_discovery(cache, "MX")["status"], "rate_limited")
            self.assertEqual(regional_discovery.refresh_regional_discovery(cache, "ES")["status"], "rate_limited")
            self.assertEqual(build.call_count, 2)
        self.assertEqual(regional_discovery.read_regional_discovery(cache, "MX"), previous)
        self.assertIsNone(regional_discovery.read_regional_discovery(cache, "ES"))

    def test_home_with_snapshot_needs_no_spotify_and_separates_editorial_items(self):
        payload = {"albums": [], "artists": [], "moreAlbums": [], "moreArtists": [], "source": "fixture"}
        curated = {"albums": [], "artists": [{"id": "curated", "name": "Fixture"}], "recent": []}
        with (
            patch("src.blueprints.mobile.home.get_valid_spotify_token", return_value=None),
            patch("src.blueprints.mobile.home.read_regional_discovery", return_value=curated),
            patch("src.blueprints.mobile.home.get_cache", return_value=None),
            patch("src.blueprints.mobile.home._build_personal_home_overlay", return_value={
                "ratingPlays": [], "ratingCandidates": [], "recentlyListened": [], "listeningArtists": [],
            }),
            patch("src.blueprints.mobile.home.get_home_public_inputs", return_value=({"artist": []}, 0)),
            patch("src.blueprints.mobile.home.build_db_home", return_value=payload),
            patch("src.blueprints.mobile.home.recent_cached_artist_releases", return_value=[]),
            patch("src.blueprints.mobile.home.fetch_spotify_home") as upstream,
        ):
            raw, _ = build_mobile_home(Mock(), {"_id": "fixture"}, "fixture")
        response = _apply_regional_discovery(raw, curated, "MX")
        upstream.assert_not_called()
        self.assertEqual(response["artistSource"], "editorial")
        self.assertEqual(response["albumSource"], "editorial_catalog")
        self.assertEqual([a["id"] for a in response["artists"]], ["curated"])
        self.assertEqual(raw["artists"], [])

    def test_missing_covered_market_does_not_promote_general_catalog_as_regional(self):
        album = {"id": "general-album", "name": "Álbum general", "image": "https://example.invalid/album"}
        artist = {"id": "general-artist", "name": "Artista general", "image": "https://example.invalid/artist"}
        raw = {"albums": [album], "artists": [artist], "moreAlbums": [album], "moreArtists": []}

        response = _apply_regional_discovery(raw, None, "MX")

        self.assertEqual(response["albumSource"], "editorial_unavailable")
        self.assertEqual(response["albums"], [])
        self.assertEqual(response["artists"], [])
        self.assertEqual(response["moreAlbums"], [])
        self.assertEqual(response["moreArtists"], [artist])
        self.assertEqual(_apply_regional_discovery(raw, None, "FR"), raw)

    def test_explore_only_contains_remaining_regional_albums(self):
        raw = {"albums": [{"id": "general"}], "moreAlbums": [{"id": "other"}],
               "artists": [], "moreArtists": []}
        albums = [{"id": str(i), "name": str(i), "image": f"https://example.invalid/{i}"} for i in range(8)]
        editorial = {"artists": [{"id": "local"}], "recent": albums[:6], "albums": albums}
        for market in ("ES", "MX"):
            result = _apply_regional_discovery(raw, editorial, market)
            self.assertEqual(result["moreAlbums"], albums[5:])

    def test_artists_and_discovery_albums_rotate_daily_while_recent_releases_stay_first(self):
        raw = {"albums": [], "artists": [], "moreAlbums": [], "moreArtists": []}
        artists = [{"id": f"artist-{i}", "name": f"Artista {i}"} for i in range(3)]
        albums = [{"id": f"album-{i}", "name": f"Álbum {i}"} for i in range(6)]
        curated = {"artists": artists, "albums": albums, "recent": []}
        today = date(2026, 12, 9)
        tomorrow = today + timedelta(days=1)

        first = _apply_regional_discovery(raw, curated, "MX", today=today)
        second = _apply_regional_discovery(raw, curated, "MX", today=tomorrow)

        self.assertEqual(second["artists"], first["artists"][1:] + first["artists"][:1])
        self.assertEqual(second["albums"][:4], first["albums"][1:])
        recent = {**curated, "recent": albums[:2]}
        for day in (today, tomorrow):
            self.assertEqual(_apply_regional_discovery(raw, recent, "MX", today=day)["albums"], albums[:2])
