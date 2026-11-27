from datetime import datetime, timedelta, timezone


class SupabaseArtistReleasesRepository:
    table = "artist_releases"
    refresh_table = "artist_release_refreshes"

    def __init__(self, client):
        self.client = client

    def upsert_many(self, artist_id, releases, *, last_refreshed_at=None):
        if not artist_id or not releases:
            return []
        refreshed_at = last_refreshed_at or datetime.now(timezone.utc).isoformat()
        payloads = []
        for release in releases:
            album_id = release.get("id") or release.get("entityId") or release.get("album_id")
            if not album_id:
                continue
            release_date = release.get("release_date")
            payloads.append({
                "artist_id": str(artist_id),
                "album_id": str(album_id),
                "release_group": release.get("album_group") or release.get("album_type") or "album",
                "name": release.get("name") or release.get("title"),
                "image": release.get("image") or release.get("cover_image"),
                "artist": release.get("artist"),
                "release_date": release_date,
                "release_year": self._release_year(release_date),
                "total_tracks": release.get("total_tracks"),
                "spotify_url": release.get("url"),
                "metadata": {
                    "artists": release.get("artists") or [],
                    "albumType": release.get("album_type"),
                },
                "last_refreshed_at": refreshed_at,
            })
        if not payloads:
            return []
        return self.client.upsert_many(self.table, payloads, on_conflict="artist_id,album_id", returning=False)

    def list_for_artist(self, artist_id, release_type="albums", limit=30, offset=0):
        groups = "album" if release_type == "albums" else "single,appears_on,compilation"
        return self.client.select(
            self.table,
            artist_id=str(artist_id),
            release_group_in=groups,
            order="release_date.desc.nullslast",
            limit=limit,
            offset=offset,
        )

    def recent_for_artists(self, artist_ids, since, *, limit=20):
        return self.client.select(
            self.table,
            artist_id_in=",".join(artist_ids),
            release_group_in="album,single,compilation",
            release_date_gte=since.isoformat(),
            order="release_date.desc.nullslast",
            limit=limit,
        )

    def count_for_artist(self, artist_id, release_type="albums"):
        groups = "album" if release_type == "albums" else "single,appears_on,compilation"
        return self.client.count(self.table, artist_id=str(artist_id), release_group_in=groups)

    def counts_for_artist(self, artist_id):
        return {
            "albums": self.count_for_artist(artist_id, "albums"),
            "singles": self.count_for_artist(artist_id, "singles"),
        }

    def refresh_state(self, artist_id):
        return self.client.select_one(self.refresh_table, artist_id=str(artist_id))

    def should_refresh(self, artist_id, *, max_age_hours=12, force=False):
        if force:
            return True
        state = self.refresh_state(artist_id)
        if not state:
            return True
        if state.get("status") == "running" and not self._older_than(state.get("last_started_at"), minutes=30):
            return False
        return self._older_than(state.get("last_completed_at"), hours=max_age_hours)

    def mark_refresh_started(self, artist_id):
        return self._upsert_refresh_state(artist_id, {
            "status": "running",
            "last_started_at": datetime.now(timezone.utc).isoformat(),
            "error": None,
        })

    def mark_refresh_completed(self, artist_id, album_count=0, single_count=0):
        now = datetime.now(timezone.utc).isoformat()
        return self._upsert_refresh_state(artist_id, {
            "status": "completed",
            "last_completed_at": now,
            "error": None,
            "album_count": album_count,
            "single_count": single_count,
        })

    def mark_refresh_failed(self, artist_id, error):
        return self._upsert_refresh_state(artist_id, {
            "status": "failed",
            "error": str(error)[:500],
        })

    def _upsert_refresh_state(self, artist_id, patch):
        existing = self.refresh_state(artist_id)
        payload = {"artist_id": str(artist_id), **patch}
        if existing:
            rows = self.client.update(self.refresh_table, {"artist_id": str(artist_id)}, payload)
            return rows[0] if rows else existing
        return self.client.insert_one(self.refresh_table, payload)

    def _release_year(self, release_date):
        try:
            return int(str(release_date)[:4]) if release_date else None
        except ValueError:
            return None

    def _older_than(self, value, *, hours=0, minutes=0):
        if not value:
            return True
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            if not parsed.tzinfo:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return datetime.now(timezone.utc) - parsed > timedelta(hours=hours, minutes=minutes)
        except ValueError:
            return True
