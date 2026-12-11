from unittest import TestCase
from unittest.mock import MagicMock, patch

from src.services.artist_releases import artist_release_page_from_spotify
from src.services.music_catalog import ensure_album_tracks, resolve_music_entity


class EphemeralCatalogReadTests(TestCase):
    def test_catalog_read_resolves_album_without_writing_provider_metadata(self):
        repos = MagicMock()
        repos.music_entities.find.return_value = None
        provider = MagicMock()
        provider.album.return_value = {
            "name": "Fixture album", "total_tracks": 1,
            "artists": [{"id": "artist-fixture", "name": "Fixture artist"}],
            "images": [{"url": "https://example.test/image"}],
            "tracks": {"items": [{"id": "track-fixture", "name": "Fixture track"}]},
        }

        with patch("src.services.music_catalog.spotipy.Spotify", return_value=provider):
            resolved = resolve_music_entity(repos, "album", "album-fixture", "test-token")
            enriched = ensure_album_tracks(repos, resolved, "album-fixture", "test-token")
            self.assertEqual(enriched["metadata"]["tracks"][0]["id"], "track-fixture")
            self.assertEqual(enriched["spotify_id"], "album-fixture")
            provider.album.assert_called_once()
            repos.music_entities.upsert.assert_not_called()

            resolve_music_entity(repos, "album", "album-fixture", "test-token", persist=True)
            repos.music_entities.upsert.assert_called_once()

    def test_artist_release_page_does_not_write_permanent_rows(self):
        repos = MagicMock()
        provider = MagicMock()
        provider.artist_albums.return_value = {
            "items": [{"id": "album-fixture", "name": "Fixture album", "images": [{"url": "https://example.test/image"}]}],
            "total": 1,
        }
        with patch("src.services.artist_releases.spotipy.Spotify", return_value=provider):
            page = artist_release_page_from_spotify(repos, "artist-fixture", "test-token")
        self.assertEqual(page["releases"][0]["id"], "album-fixture")
        repos.music_entities.upsert.assert_not_called()
        repos.artist_releases.upsert_many.assert_not_called()
