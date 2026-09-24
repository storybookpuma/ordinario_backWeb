import requests


ALLOWED_TABLES = {
    "app_users",
    "artist_release_refreshes",
    "artist_releases",
    "comment_reactions",
    "comments",
    "content_reports",
    "favorites",
    "follows",
    "music_entities",
    "music_signals",
    "notifications",
    "ratings",
    "reviews",
    "spotify_import_batches",
    "spotify_profiles",
    "spotify_sync_snapshots",
    "subscription_events",
    "taste_profiles",
    "user_blocks",
    "user_notification_counters",
    "user_similarity_edges",
}

ALLOWED_RPCS = {
    "activity_feed",
    "entity_comment_count",
    "finish_spotify_history_import",
    "rating_summary",
    "top_rated_entities",
}

ALLOWED_FILTER_SUFFIXES = ("_ilike", "_in", "_lt", "_lte", "_gt", "_gte")


class SupabaseRestClient:
    def __init__(self, url, service_role_key):
        self.base_url = f"{url.rstrip('/')}/rest/v1"
        self.headers = {
            "apikey": service_role_key,
            "Authorization": f"Bearer {service_role_key}",
            "Content-Type": "application/json",
        }
        self.session = requests.Session()

    def select_one(self, table, **filters):
        rows = self.select(table, limit=1, **filters)
        return rows[0] if rows else None

    def select(self, table, limit=None, order=None, offset=None, columns=None, raw_filters=None, **filters):
        self._validate_table(table)
        params = self._eq_filters(filters)
        if raw_filters:
            params.update(raw_filters)
        if limit is not None:
            params["limit"] = str(limit)
        if offset is not None:
            params["offset"] = str(offset)
        if order is not None:
            params["order"] = order
        if columns is not None:
            params["select"] = columns

        response = self.session.get(
            f"{self.base_url}/{table}",
            headers=self.headers,
            params=params,
            timeout=30,
        )
        response.raise_for_status()
        return response.json()

    def insert_one(self, table, payload):
        self._validate_table(table)
        response = self.session.post(
            f"{self.base_url}/{table}",
            headers={**self.headers, "Prefer": "return=representation"},
            json=payload,
            timeout=30,
        )
        response.raise_for_status()
        rows = response.json()
        return rows[0] if rows else None

    def insert_many(self, table, payloads, *, returning=True):
        self._validate_table(table)
        if not payloads:
            return []
        prefer = "return=representation" if returning else "return=minimal"
        response = self.session.post(
            f"{self.base_url}/{table}",
            headers={**self.headers, "Prefer": prefer},
            json=payloads,
            timeout=60,
        )
        response.raise_for_status()
        return response.json() if returning else []

    def upsert_many(self, table, payloads, *, on_conflict, returning=False):
        self._validate_table(table)
        if not payloads:
            return []
        prefer = "resolution=merge-duplicates"
        prefer = f"{prefer},return=representation" if returning else f"{prefer},return=minimal"
        response = self.session.post(
            f"{self.base_url}/{table}",
            headers={**self.headers, "Prefer": prefer},
            params={"on_conflict": on_conflict},
            json=payloads,
            timeout=60,
        )
        response.raise_for_status()
        return response.json() if returning else []

    def update(self, table, filters, payload):
        self._validate_table(table)
        params = self._eq_filters(filters)
        response = self.session.patch(
            f"{self.base_url}/{table}",
            headers={**self.headers, "Prefer": "return=representation"},
            params=params,
            json=payload,
            timeout=30,
        )
        response.raise_for_status()
        return response.json()

    def delete(self, table, **filters):
        self._validate_table(table)
        response = self.session.delete(
            f"{self.base_url}/{table}",
            headers=self.headers,
            params=self._eq_filters(filters),
            timeout=30,
        )
        response.raise_for_status()
        return response.text

    def delete_where(self, table, filters):
        self._validate_table(table)
        response = self.session.delete(
            f"{self.base_url}/{table}",
            headers=self.headers,
            params=self._eq_filters(filters),
            timeout=60,
        )
        response.raise_for_status()
        return response.text

    def count(self, table, **filters):
        self._validate_table(table)
        response = self.session.get(
            f"{self.base_url}/{table}",
            headers={**self.headers, "Prefer": "count=exact"},
            params={**self._eq_filters(filters), "select": "*"},
            timeout=30,
        )
        response.raise_for_status()
        content_range = response.headers.get("Content-Range", "")
        try:
            return int(content_range.rsplit("/", 1)[1])
        except (IndexError, TypeError, ValueError):
            return len(response.json())

    def upload_storage(self, bucket, path, file_bytes, content_type="application/octet-stream"):
        storage_url = f"{self.base_url.replace('/rest/v1', '')}/storage/v1/object/{bucket}/{path}"
        response = self.session.post(
            storage_url,
            headers={
                "apikey": self.headers["apikey"],
                "Authorization": self.headers["Authorization"],
                "Content-Type": content_type,
                "x-upsert": "true",
            },
            data=file_bytes,
            timeout=30,
        )
        response.raise_for_status()
        return response.json()

    def delete_storage(self, bucket, path):
        storage_url = f"{self.base_url.replace('/rest/v1', '')}/storage/v1/object/{bucket}/{path}"
        response = self.session.delete(
            storage_url,
            headers={
                "apikey": self.headers["apikey"],
                "Authorization": self.headers["Authorization"],
            },
            timeout=30,
        )
        response.raise_for_status()
        return response.text

    def public_storage_url(self, bucket, path):
        base = self.base_url.replace("/rest/v1", "")
        return f"{base}/storage/v1/object/public/{bucket}/{path}"

    def rpc(self, function_name, payload):
        if function_name not in ALLOWED_RPCS:
            raise ValueError(f"RPC is not allowed: {function_name}")
        response = self.session.post(
            f"{self.base_url}/rpc/{function_name}",
            headers=self.headers,
            json=payload,
            timeout=30,
        )
        response.raise_for_status()
        return response.json()

    def _eq_filters(self, filters):
        result = {}
        for key, value in filters.items():
            self._validate_filter_key(key)
            if key.endswith("_ilike"):
                result[key.replace("_ilike", "")] = f"ilike.{value}"
            elif key.endswith("_in"):
                result[key.replace("_in", "")] = f"in.({value})"
            elif key.endswith("_lt"):
                result[key.replace("_lt", "")] = f"lt.{value}"
            elif key.endswith("_lte"):
                result[key.replace("_lte", "")] = f"lte.{value}"
            elif key.endswith("_gt"):
                result[key.replace("_gt", "")] = f"gt.{value}"
            elif key.endswith("_gte"):
                result[key.replace("_gte", "")] = f"gte.{value}"
            elif isinstance(value, str) and value.startswith("is."):
                result[key] = value
            else:
                result[key] = f"eq.{value}"
        return result

    def _validate_table(self, table):
        if table not in ALLOWED_TABLES:
            raise ValueError(f"Table is not allowed: {table}")

    def _validate_filter_key(self, key):
        base_key = key
        for suffix in ALLOWED_FILTER_SUFFIXES:
            if key.endswith(suffix):
                base_key = key[:-len(suffix)]
                break
        if not base_key.replace("_", "").isalnum():
            raise ValueError(f"Invalid filter key: {key}")


def create_supabase_client(app):
    url = app.config.get("SUPABASE_URL")
    service_role_key = app.config.get("SUPABASE_SERVICE_ROLE_KEY")

    if not url or not service_role_key:
        raise RuntimeError(
            "SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY are required when using Supabase."
        )

    return SupabaseRestClient(url, service_role_key)
