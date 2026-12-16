import importlib
import unittest
from unittest.mock import MagicMock
from uuid import UUID

from src.repositories.supabase.music_signals_repository import SupabaseMusicSignalsRepository
from src.utils.cache import TimedCache
from src.utils.timestamp_cursor import encode_timestamp_cursor, parse_timestamp_cursor


class TasteWallCursorTests(unittest.TestCase):
    def setUp(self):
        self.older = "2026-11-01T00:00:00Z"
        self.stamp = "2026-11-02T00:00:00+00:00"
        self.transport = MagicMock()
        self.repos = MagicMock()
        self.repos.music_signals = SupabaseMusicSignalsRepository(self.transport)
        self.user = {"_id": "viewer", "username": "synthetic", "following": []}
        self.repos.users.find_basic_by_identity.return_value = self.user
        self.repos.users.find_session_by_identity.return_value = self.user
        self.repos.users.social_counts_for.return_value = {"followers": 0, "following": 0}
        self.repos.favorites.list_with_total.return_value = ([], 0)
        self.repos.favorites.count_for_user.return_value = 0
        app_module = importlib.import_module("src.app")
        self.app = app_module.create_app({"TESTING": True}, repos=self.repos, cache=TimedCache())
        self.client = self.app.test_client()
        with self.app.app_context():
            self.headers = {"Authorization": f"Bearer {app_module.create_session_token('viewer')}"}

    @staticmethod
    def row(index, stamp):
        return {"id": str(UUID(int=index)), "occurred_at": stamp, "entity_type": "song",
                "entity_id": f"song-{index}", "source": "songbox"}

    def test_taste_wall_uses_last_returned_row_not_lookahead_and_accepts_legacy(self):
        first = [self.row(i, self.stamp) for i in reversed(range(2, 13))]
        second = [self.row(2, self.stamp), self.row(1, self.older)]
        self.transport.select.side_effect = [first, second, [second[1]]]
        path = "/taste/wall"

        result = self.client.get(path, query_string={"limit": 10}, headers=self.headers)
        self.assertEqual(result.status_code, 200)
        token = result.json["nextCursor"]
        self.assertEqual(parse_timestamp_cursor(token), (self.stamp, first[9]["id"]))
        self.assertTrue(result.json["hasMore"])
        self.assertEqual(result.json["totalSignals"], 10)

        result = self.client.get(path, query_string={"limit": 10, "cursor": token}, headers=self.headers)
        self.assertEqual(result.status_code, 200)
        self.assertEqual([item["entityId"] for item in result.json["recentItems"]], ["song-2", "song-1"])
        self.assertIsNone(result.json["nextCursor"])
        self.assertFalse(result.json["hasMore"])
        second_query = self.transport.select.call_args.kwargs
        self.assertEqual(second_query["order"], "occurred_at.desc,id.desc")
        self.assertIn(first[9]["id"], second_query["raw_filters"]["or"])
        self.assertEqual(second_query["limit"], 11)

        result = self.client.get(path, query_string={"limit": 10, "cursor": self.stamp}, headers=self.headers)
        self.assertEqual(result.json["recentItems"][0]["entityId"], "song-1")
        self.assertEqual(self.transport.select.call_args.kwargs["raw_filters"], {"occurred_at": f"lt.{self.stamp}"})
        result = self.client.get(path, query_string={"cursor": "broken"}, headers=self.headers)
        self.assertEqual(result.status_code, 400)
        self.assertEqual(result.json["code"], "invalid_cursor")

    def test_profile_initial_taste_wall_cursor_matches_paginated_contract(self):
        first = [self.row(i, self.stamp) for i in reversed(range(1, 52))]
        self.transport.select.return_value = first
        result = self.client.get("/mobile/profile/me", headers=self.headers)
        self.assertEqual(result.status_code, 200)
        payload = result.json["tasteWall"]
        self.assertEqual(payload["nextCursor"], encode_timestamp_cursor(self.stamp, first[49]["id"]))
        self.assertTrue(payload["hasMore"])

    def test_both_taste_wall_routes_preserve_their_complete_item_contracts(self):
        def signal(index, entity_type, entity_id, source, strength, metadata, **extra):
            return {
                "id": str(UUID(int=index)), "occurred_at": self.stamp,
                "entity_type": entity_type, "entity_id": entity_id, "source": source,
                "signal_type": "review", "strength": strength, "metadata": metadata, **extra,
            }

        self.transport.select.return_value = [
            signal(8, "song", "shared", "songbox", .3, {"name": "Recent song"}),
            signal(7, "album", "album-2", "spotify_api", .6, {"album": "Album label"}),
            signal(6, "song", "shared", "songbox", .9, {"name": "Pinned song"}),
            signal(5, "profile", "ignored", "songbox", 1, {}),
            signal(4, "artist", "artist-4", "songbox", .6, {"name": "Artist label"}, signalType="rating"),
            signal(3, "song", None, "spotify_import", .2, {"album": "Track album"}, spotifyId="spotify-3"),
            signal(2, "song", None, "spotify_import", .1, {}, spotify_id="spotify-2"),
        ]

        common = {
            "currentEra": "Track diary era", "totalSignals": 7, "dominantType": "Songs",
            "sourceCounts": {"songbox": 4, "spotify_api": 1, "spotify_import": 2},
            "hasMore": False, "nextCursor": None,
        }

        def expected(*, profile):
            def item(kind, id_, name, source, strength, signal_type="review"):
                result = {
                    "entityType": kind, "entityId": id_, "name": name, "image": None,
                    "artist": None, "source": source, "signalType": signal_type,
                }
                if not profile:
                    result["strength"] = strength
                return result

            album = item("album", "album-2", "Album label" if profile else "album-2", "spotify_api", .6)
            artist = item("artist", "artist-4", "Artist label", "songbox", .6, "rating")
            track = item("song", "spotify-3", "Track album" if profile else None, "spotify_import", .2)
            return {
                **common,
                "pinnedItems": [item("song", "shared", "Pinned song", "songbox", .9), album, artist, track],
                "recentItems": [item("song", "shared", "Recent song", "songbox", .3), album, artist, track],
            }

        standalone = self.client.get("/taste/wall", headers=self.headers)
        embedded = self.client.get("/mobile/profile/me", headers=self.headers)
        self.assertEqual((standalone.status_code, embedded.status_code), (200, 200))
        self.assertEqual(standalone.json, expected(profile=False))
        self.assertEqual(embedded.json["tasteWall"], expected(profile=True))

    def test_empty_taste_wall_matches_for_both_routes(self):
        self.transport.select.return_value = []
        expected = {
            "currentEra": "Building a taste archive", "totalSignals": 0, "dominantType": "None yet",
            "pinnedItems": [], "recentItems": [], "sourceCounts": {}, "nextCursor": None, "hasMore": False,
        }
        self.assertEqual(self.client.get("/taste/wall", headers=self.headers).json, expected)
        self.assertEqual(self.client.get("/mobile/profile/me", headers=self.headers).json["tasteWall"], expected)
