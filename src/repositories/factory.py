from .supabase.artist_releases_repository import SupabaseArtistReleasesRepository
from .supabase.comments_repository import SupabaseCommentsRepository
from .supabase.favorites_repository import SupabaseFavoritesRepository
from .supabase.music_entities_repository import SupabaseMusicEntitiesRepository
from .supabase.music_signals_repository import SupabaseMusicSignalsRepository
from .supabase.notifications_repository import SupabaseNotificationsRepository
from .supabase.profile_journal_repository import SupabaseProfileJournalRepository
from .supabase.ratings_repository import SupabaseRatingsRepository
from .supabase.reviews_repository import SupabaseReviewsRepository
from .supabase.spotify_profiles_repository import SupabaseSpotifyProfilesRepository
from .supabase.spotify_sync_snapshots_repository import (
    SupabaseSpotifyImportBatchesRepository,
    SupabaseSpotifySyncSnapshotsRepository,
)
from .supabase.taste_profiles_repository import SupabaseTasteProfilesRepository
from .supabase.users_repository import SupabaseUsersRepository
from .supabase_client import create_supabase_client


class Repositories:
    def __init__(self, users, comments, favorites, ratings, reviews, music_signals, spotify_profiles, music_entities, artist_releases, spotify_sync_snapshots, spotify_import_batches, taste_profiles, notifications, profile_journal=None):
        self.users = users
        self.comments = comments
        self.favorites = favorites
        self.ratings = ratings
        self.reviews = reviews
        self.music_signals = music_signals
        self.spotify_profiles = spotify_profiles
        self.music_entities = music_entities
        self.artist_releases = artist_releases
        self.spotify_sync_snapshots = spotify_sync_snapshots
        self.spotify_import_batches = spotify_import_batches
        self.taste_profiles = taste_profiles
        self.notifications = notifications
        self.profile_journal = profile_journal


def create_repositories(app):
    client = create_supabase_client(app)
    app.extensions = getattr(app, "extensions", {})
    app.extensions["supabase"] = client
    return Repositories(
        users=SupabaseUsersRepository(client),
        comments=SupabaseCommentsRepository(client),
        favorites=SupabaseFavoritesRepository(client),
        ratings=SupabaseRatingsRepository(client),
        reviews=SupabaseReviewsRepository(client),
        music_signals=SupabaseMusicSignalsRepository(client),
        spotify_profiles=SupabaseSpotifyProfilesRepository(client),
        music_entities=SupabaseMusicEntitiesRepository(client),
        artist_releases=SupabaseArtistReleasesRepository(client),
        spotify_sync_snapshots=SupabaseSpotifySyncSnapshotsRepository(client),
        spotify_import_batches=SupabaseSpotifyImportBatchesRepository(client),
        taste_profiles=SupabaseTasteProfilesRepository(client),
        notifications=SupabaseNotificationsRepository(client),
        profile_journal=SupabaseProfileJournalRepository(client),
    )
