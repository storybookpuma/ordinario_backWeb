class SupabaseMusicEntitiesRepository:
    table = "music_entities"

    def __init__(self, client):
        self.client = client

    def upsert(self, entity_type, spotify_id, name, image=None, artist=None, album=None, spotify_url=None, metadata=None):
        payload = {
            "entity_type": entity_type,
            "spotify_id": spotify_id,
            "name": name,
            "image": image,
            "artist": artist,
            "album": album,
            "spotify_url": spotify_url,
            "metadata": metadata or {},
        }
        existing = self.client.select_one(self.table, entity_type=entity_type, spotify_id=spotify_id)
        if existing:
            rows = self.client.update(self.table, {"entity_type": entity_type, "spotify_id": spotify_id}, payload)
            return rows[0] if rows else existing
        return self.client.insert_one(self.table, payload)

    def upsert_many(self, payloads):
        return self.client.upsert_many(self.table, payloads, on_conflict="entity_type,spotify_id", returning=False)

    def find(self, entity_type, spotify_id):
        return self.client.select_one(self.table, entity_type=entity_type, spotify_id=spotify_id)

    def find_many(self, entity_type, spotify_ids):
        ids = [str(spotify_id) for spotify_id in spotify_ids if spotify_id]
        if not ids:
            return []
        return self.client.select(self.table, entity_type=entity_type, spotify_id_in=",".join(ids))

    def recent_by_type(self, entity_type, limit=20):
        return self.client.select(
            self.table,
            entity_type=entity_type,
            order="updated_at.desc",
            limit=limit,
        )

    def releases_for_artist(self, artist_name, release_type="albums", limit=30, offset=0):
        if not artist_name:
            return []
        album_group_filter = "eq.album" if release_type == "albums" else "in.(single,appears_on,compilation)"
        return self.client.select(
            self.table,
            entity_type="album",
            artist_ilike=f"%{artist_name}%",
            order="updated_at.desc",
            limit=limit,
            offset=offset,
            raw_filters={"metadata->>album_group": album_group_filter},
        )

    def search(self, entity_type, query, limit=10, offset=0):
        if not query:
            return []
        # One ordered union so offset applies to the unique catalog, not each branch.
        # Quotes and backslashes must be escaped inside PostgREST logical filters.
        escaped = query.replace("\\", "\\\\").replace('"', '\\"')
        pattern = f'"%{escaped}%"'
        return self.client.select(
            self.table,
            entity_type=entity_type,
            order="updated_at.desc,spotify_id.asc",
            limit=limit,
            offset=offset,
            raw_filters={"or": f"(name.ilike.{pattern},artist.ilike.{pattern})"},
        )

    def insert_search_cards(self, payloads):
        # Search rows have limited metadata. Do not overwrite full existing records.
        return self.client.upsert_many(
            self.table, payloads, on_conflict="entity_type,spotify_id",
            ignore_duplicates=True, returning=False,
        )
