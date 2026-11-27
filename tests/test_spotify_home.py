import unittest
from datetime import date
from unittest.mock import Mock, patch

from src.blueprints.mobile.home import (
    _blend_fresh_home_payload,
    _build_personal_home_overlay,
    _ordered_releases,
    _rating_suggestions,
)
from src.services.spotify_home import fetch_spotify_home


def card(entity_id, entity_type, release_date=None):
    return {
        "id": entity_id, "entityType": entity_type, "name": f"Name {entity_id}",
        "image": "https://example.com/image.jpg", "release_date": release_date,
    }


class SpotifyHomeTests(unittest.TestCase):
    @patch("src.services.spotify_home.spotipy.Spotify")
    def test_release_search_uses_current_endpoint_with_supported_page_size(self, spotify):
        client = spotify.return_value
        client.search.side_effect = [
            {"albums": {"items": [{"id": "first"}], "next": "next"}},
            {"albums": {"items": [{"id": "second"}], "next": None}},
        ]
        client.current_user_top_artists.return_value = {"items": [{"id": "artist", "name": "Artist"}]}
        client.current_user_recently_played.return_value = {"items": [
            {"track": None},
            {"track": {"id": "local", "is_local": True}},
            {"track": {"id": "track"}, "played_at": "2026-11-26T01:00:00Z"},
        ]}

        payload = fetch_spotify_home("token", signed_in=True)

        self.assertEqual([item["id"] for item in payload["albums"]], ["first", "second"])
        self.assertEqual([item["id"] for item in payload["artists"]], ["artist"])
        self.assertEqual([item["id"] for item in payload["recentlyListened"]], ["track"])
        self.assertEqual(payload["recentlyListened"][0]["playedAt"], "2026-11-26T01:00:00Z")
        self.assertEqual([call.kwargs for call in client.search.call_args_list], [
            {"q": "tag:new", "type": "album", "limit": 10, "offset": 0, "market": None},
            {"q": "tag:new", "type": "album", "limit": 10, "offset": 10, "market": None},
        ])
        client.new_releases.assert_not_called()
        client.artists.assert_not_called()

    @patch("src.services.spotify_home.spotipy.Spotify")
    def test_catalog_auth_does_not_request_private_spotify_data(self, spotify):
        client = spotify.return_value
        client.search.return_value = {"albums": {"items": []}}
        self.assertEqual(fetch_spotify_home("app-token", signed_in=False), {"albums": []})
        client.current_user_top_artists.assert_not_called()
        client.current_user_recently_played.assert_not_called()

    def test_live_releases_artists_and_recent_listening_are_kept_separate(self):
        old = card("catalog", "album", "2000-01-01")
        newer = card("newer", "album", "2026-11-26")
        older = card("older", "album", "2026-11-25")
        recent = [card("first", "song"), card("second", "song")]
        fallback = {
            "albums": [old, newer], "moreAlbums": [older, old],
            "artists": [card("catalog-artist", "artist")], "moreArtists": [],
            "recentlyListened": [card("not-played", "song")],
        }
        live = {"albums": [older, newer], "artists": [card("top", "artist")], "recentlyListened": recent}
        result = _blend_fresh_home_payload(live, fallback)
        self.assertEqual(result["albums"], [newer, older])
        self.assertEqual(result["moreAlbums"], [old])
        self.assertEqual(result["artists"], [{**live["artists"][0], "isTopListeningArtist": True}])
        self.assertEqual(result["recentlyListened"], recent)
        self.assertEqual(_blend_fresh_home_payload({**live, "recentlyListened": []}, fallback)["recentlyListened"], [])
        self.assertEqual(_blend_fresh_home_payload({"albums": [newer]}, fallback)["artists"], fallback["artists"])

    def test_fallback_history_uses_only_confirmed_plays_and_keeps_most_recent_by_track(self):
        repos = Mock()
        repos.taste_profiles.get_for_user.return_value = {}
        repos.music_entities.find_many.return_value = []

        def signal(track, source, kind, played_at, **metadata):
            return {
                "source": source, "signal_type": kind, "entity_type": "song", "entity_id": track,
                "occurred_at": played_at, "metadata": {"name": f"Track {track}", **metadata},
            }

        latest = "2026-11-26T08:00:00Z"
        repos.music_signals.list_for_user.return_value = [
            signal("same", "songbox", "rating", latest),
            signal("top", "spotify_api", "top_track", latest),
            signal("same", "spotify_api", "recent_play", latest, playedAt=latest),
            signal("skipped", "spotify_import", "imported_play", latest, msPlayed=100, skipped=True),
            signal("same", "spotify_import", "imported_play", "2026-11-25T22:00:00Z", msPlayed=95000),
            signal("imported", "spotify_import", "imported_play", "2026-11-25T20:00:00Z", msPlayed=120000),
        ]
        overlay = _build_personal_home_overlay(repos, {"_id": "user"}, 123)
        self.assertEqual(
            [(track["id"], track["playedAt"]) for track in overlay["recentlyListened"]],
            [("same", latest), ("imported", "2026-11-25T20:00:00Z")],
        )

    def test_pending_suggestions_check_current_ratings_and_require_distinct_replays(self):
        repos = Mock()
        repos.ratings.rated_entity_ids.return_value = {"rated"}
        once = {**card("once", "song"), "playedAt": "one"}
        repeated = [{**card("replayed", "song"), "playedAt": played_at} for played_at in ("one", "two")]
        from_profile = [card(track, "song") for track in ("rated", "profile1", "profile2", "profile3")]
        result = _rating_suggestions(repos, "user", [once, once, *repeated], from_profile, [])
        self.assertEqual([track["id"] for track in result], ["replayed", "profile1", "profile2"])
        repos.ratings.rated_entity_ids.assert_called_once_with(
            "song", ["replayed", "rated", "profile1", "profile2", "profile3"], "user",
        )

    def test_prioritizes_only_recent_releases_from_listening_artists(self):
        albums = [
            {**card("older", "album", "2025-12-01"), "artist_ids": ["artist-id"]},
            card("today", "album", "2026-11-26"),
            {**card("matched-id", "album", "2026-11-25"), "artist_ids": ["artist-id"]},
            {**card("matched-name", "album", "2026-11-24"), "artists": ["favorite band"]},
            {**card("partial", "album", "2026-11"), "artists": ["Favorite Band"]},
        ]
        releases = _ordered_releases(
            albums, [{"id": "artist-id", "name": "Favorite Band"}], today=date(2026, 11, 26),
        )
        self.assertEqual([album["id"] for album in releases], ["matched-id", "matched-name", "today", "partial", "older"])
        self.assertEqual([album["id"] for album in releases if album.get("fromListeningArtist")], ["matched-id", "matched-name"])
