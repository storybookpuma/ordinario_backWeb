import importlib
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import UUID

from src.repositories.supabase.favorites_repository import SupabaseFavoritesRepository
from src.repositories.supabase.ratings_repository import SupabaseRatingsRepository
from src.repositories.supabase.reviews_repository import SupabaseReviewsRepository
from src.utils.cache import TimedCache


class CurrentStateTransport:
    def __init__(self):
        self.rows = {"ratings": [], "favorites": [], "reviews": []}
        self.requests = []

    def select(self, table, *, user_id, columns, limit, order, id_gt=None):
        self.requests.append((table, user_id, columns, limit, order, id_gt))
        rows = [
            row for row in self.rows[table]
            if row["user_id"] == user_id and (id_gt is None or row["id"] > id_gt)
        ]
        # Model PostgREST imposing a lower page limit than the caller requests.
        return sorted(rows, key=lambda row: row["id"])[:min(limit, 2)]


class TasteCurrentStateTests(unittest.TestCase):
    def setUp(self):
        self.db = CurrentStateTransport()
        self.now = datetime.now(timezone.utc)
        self.viewer = {"_id": "viewer", "email": "viewer@example.test", "plan": "plus"}
        users = MagicMock()
        users.find_basic_by_identity.return_value = self.viewer
        self.music_signals = MagicMock()
        self.import_summary = {
            "activeYears": 3, "totalHours": 15, "processedPlays": 50,
            "topTracks": [
                {"spotifyId": "favorites-only", "name": "Saved Song", "artist": "Favorite Artist"},
                {"spotifyId": "edited", "name": "Provider Track", "artist": "Provider artist"},
                {"spotifyId": "reviewed", "name": "Reviewed Song", "artist": "Review Artist"},
                {"spotifyId": "deleted", "name": "Deleted Rating Song"},
                {"spotifyId": "favorites-only", "name": "An Older Import Alias"},
            ],
        }
        self.taste_profiles = MagicMock()
        self.taste_profiles.upsert_for_user.side_effect = lambda user_id, profile: {"user_id": user_id, **profile}
        self.repos = SimpleNamespace(
            users=users, ratings=SupabaseRatingsRepository(self.db),
            favorites=SupabaseFavoritesRepository(self.db), reviews=SupabaseReviewsRepository(self.db),
            music_signals=self.music_signals, taste_profiles=self.taste_profiles,
            spotify_import_batches=SimpleNamespace(latest_completed_for_user=lambda _user: {"summary": self.import_summary}),
        )
        app_module = importlib.import_module("src.app")
        self.app = app_module.create_app({"TESTING": True}, repos=self.repos, cache=TimedCache())
        self.client = self.app.test_client()
        with self.app.app_context():
            self.headers = {"Authorization": f"Bearer {app_module.create_session_token('viewer')}"}

    def row(self, key, entity_id, *, age=1, kind="song", user="viewer", **extra):
        return {
            "id": str(UUID(int=key)), "entity_type": kind, "entity_id": entity_id, "user_id": user,
            "created_at": (self.now - timedelta(days=age)).isoformat(), **extra,
        }

    def recompute(self):
        response = self.client.post("/premium/taste-profile/recompute", headers=self.headers)
        self.assertEqual(response.status_code, 200, response.json)
        return response.json["profile"]

    def test_limits_preserve_tie_breaks_and_import_order_across_pages(self):
        from src.services.taste_profile import build_taste_profile

        ids = [f"track-{i:02}" for i in range(15)]
        self.import_summary["topTracks"] = [{"spotifyId": key} for key in ids]
        self.db.rows["favorites"] = [
            self.row(i + 1, key, artist=key) for i, key in enumerate(ids)
        ]
        signals = [
            {"entity_type": "song", "entity_id": key, "metadata": {"genres": [key]}}
            for key in reversed(ids)
        ]
        self.music_signals.list_for_user.side_effect = [signals, []]
        result = build_taste_profile(self.repos, self.viewer)
        self.assertEqual([row["entityId"] for row in result["core_taste_items"]], ids[::-1][:8])
        for field in ("current_top_artists", "inferred_genres"):
            self.assertEqual([row["name"] for row in result[field]], ids[:10])
        unrated = result["skip_listen_contrast"]["unratedObsessions"]
        self.assertEqual([row["entityId"] for row in unrated], ids[:8])

    def test_current_ratings_favorites_and_reviews_override_action_history(self):
        self.db.rows["ratings"] = [
            self.row(1, "edited", rating=8, name="Current Track Name"),
            self.row(2, "album-no-artist", kind="album", rating=4),
            self.row(3, "another-song-no-artist", rating=3),
            self.row(4, "other-user", user="other", rating=10, artist="Private name"),
        ]
        self.db.rows["favorites"] = [
            self.row(5, "favorites-only", name="Current Saved Song", artist="Favorite Artist"),
        ]
        self.db.rows["reviews"] = [
            self.row(6, "reviewed", age=20, review_text="old".ljust(800), updated_at=(self.now - timedelta(days=20)).isoformat()),
            self.row(7, "reviewed", age=1, review_text="recent", updated_at=self.now.isoformat()),
            self.row(8, "reviewed", age=1, review_text="latest tied", updated_at=self.now.isoformat()),
        ]
        events = [
            {"source": "songbox", "signal_type": "rating", "entity_type": "song", "entity_id": "edited", "metadata": {"rating": 2, "artist": "Old rating artist"}},
            {"source": "songbox", "signal_type": "rating", "entity_type": "song", "entity_id": "deleted", "metadata": {"rating": 10, "artist": "Deleted rating artist"}},
            {"source": "songbox", "signal_type": "rating", "entity_type": "song", "entity_id": "deleted", "metadata": {"rating": 0, "action": "delete"}},
            {"source": "songbox", "signal_type": "favorite", "entity_type": "song", "entity_id": "removed", "metadata": {"artist": "Removed artist"}},
        ]
        spotify_spots = [
            {**self.row(20, "edited", age=20), "occurred_at": (self.now - timedelta(days=20)).isoformat(),
             "metadata": {"name": "Old Provider Name", "artist": "Old Provider Artist"}, "strength": 0.2},
            {**self.row(21, "edited", age=2), "occurred_at": (self.now - timedelta(days=2)).isoformat(),
             "metadata": {"name": "Newest Provider Name", "artist": "Newest Provider Artist"}, "strength": 0.2},
            {**self.row(22, "removed"), "metadata": {"name": "Provider removed", "artist": "Provider only artist"}},
        ]
        archive_plays = [
            {"metadata": {"skipped": True, "msPlayed": 180000}},
            {"metadata": {"skipped": False, "msPlayed": 40000}},
            {"metadata": {"skipped": False, "msPlayed": 60000}},
            {"metadata": {"msPlayed": 220000}},
        ]
        self.music_signals.list_for_user.side_effect = lambda _user, **kw: {
            "spotify_api": spotify_spots, "spotify_import": archive_plays, "songbox": events,
        }[kw["source"]]

        profile = self.recompute()
        self.assertEqual(profile["rating_bias"], {"averageRating": 5, "ratingCount": 3, "ratedSongCount": 2, "label": "selective"})
        self.assertEqual(profile["songbox_vs_spotify_score"], {
            "overlapCount": 1, "importedTopTrackSample": 4, "ratedOrReviewedSample": 3, "alignmentPercent": 25.0,
        })
        self.assertEqual([item["entityId"] for item in profile["skip_listen_contrast"]["unratedObsessions"]],
                         ["favorites-only", "reviewed", "deleted"])
        self.assertEqual(profile["skip_listen_contrast"]["skipRateSample"], 33.3)
        self.assertEqual(profile["skip_listen_contrast"]["longPlayCountSample"], 2)
        core = {item["entityId"]: item for item in profile["core_taste_items"]}
        self.assertEqual(set(core), {"edited", "favorites-only", "reviewed"})
        self.assertEqual(core["edited"]["name"], "Current Track Name")
        self.assertEqual(core["edited"]["artist"], "Newest Provider Artist")
        self.assertEqual(profile["source_counts"], {"songbox": 5, "spotify_api": 3})
        artist_score = {item["name"]: item["score"] for item in profile["current_top_artists"]}
        self.assertEqual(artist_score["Review Artist"], 1.05)
        self.assertEqual(artist_score["Newest Provider Artist"], 2.2)
        self.assertNotIn("Old rating artist", artist_score)
        self.assertNotIn("Removed artist", artist_score)
        self.assertTrue(any(path[-1] == self.db.rows["ratings"][1]["id"] for path in self.db.requests))
        self.assertTrue(all(path[1] == "viewer" and path[4] == "id.asc" for path in self.db.requests))
        self.repos.users.update_by_id.assert_called_once()

    def test_favorite_removed_then_added_and_rating_edited_then_deleted(self):
        self.music_signals.list_for_user.return_value = []
        self.db.rows["ratings"] = [self.row(1, "edited", rating=2)]
        self.db.rows["favorites"] = [self.row(2, "favorites-only", name="First save")]
        path = [self.recompute()]
        self.db.rows["ratings"][0]["rating"] = 10
        self.db.rows["favorites"] = []
        path.append(self.recompute())
        self.db.rows["ratings"] = []
        self.db.rows["favorites"] = [self.row(3, "favorites-only", name="Saved again")]
        path.append(self.recompute())

        self.assertEqual([p["rating_bias"]["averageRating"] for p in path], [2, 10, 0])
        self.assertEqual([p["rating_bias"]["ratingCount"] for p in path], [1, 1, 0])
        self.assertEqual([p["songbox_vs_spotify_score"]["overlapCount"] for p in path], [1, 1, 0])
        self.assertEqual([next((x["name"] for x in p["core_taste_items"] if x["entityId"] == "favorites-only"), None) for p in path],
                         ["First save", None, "Saved again"])
