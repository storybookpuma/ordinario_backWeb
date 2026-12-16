import logging
import tempfile
import time

import requests
from flask import g, has_request_context

logger = logging.getLogger(__name__)


class InstrumentedSupabaseSession(requests.Session):
    def request(self, method, url, **kwargs):
        start = time.perf_counter()
        path = url.split("/rest/v1/", 1)[-1].split("/", 1)[0] if "/rest/v1/" in url else "storage"
        try:
            return super().request(method, url, **kwargs)
        finally:
            duration_ms = (time.perf_counter() - start) * 1000
            if has_request_context():
                g.supabase_calls = getattr(g, "supabase_calls", 0) + 1
                g.supabase_duration_ms = getattr(g, "supabase_duration_ms", 0.0) + duration_ms
            if duration_ms >= 500:
                logger.warning("Slow Supabase request method=%s resource=%s duration_ms=%.1f", method, path, duration_ms)


ALLOWED_TABLES = {
    "support_requests",
    "review_moderators",
    "password_reset_links",
    "account_deletion_cleanup",
    "spotify_import_staging",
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
    "profile_featured_reviews",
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
    "clear_spotify_data",
    "accept_community_rules",
    "report_songbox_profile", "pending_profile_reports", "decide_profile_report",
    "pending_review_reports",
    "resolve_review_report",
    "consume_password_reset",
    "delete_songbox_account",
    "expire_spotify_imports",
    "activity_feed",
    "activity_feed_page",
    "entity_comment_count",
    "finish_spotify_history_import",
    "profile_social_counts",
    "profile_music_journal",
    "profile_music_journal_page",
    "profile_own_music_journal_page",
    "set_profile_featured_review",
    "reconcile_revenuecat_entitlement",
    "rating_summary",
    "top_rated_entities",
    "songbox_community_chart",
    "credit_rated_work",
    "songbox_artist_highlights",
    "songbox_profile_overlap",
    "songbox_profile_ratings",
    "songbox_pending_favorites",
    "songbox_badge_progress",
}

ALLOWED_FILTER_SUFFIXES = ("_ilike", "_in", "_lt", "_lte", "_gt", "_gte")


class SupabaseRestClient:
    def __init__(self, url, service_role_key, public_url=None):
        self.base_url = f"{url.rstrip('/')}/rest/v1"
        self.public_url = (public_url or url).rstrip("/")
        self.headers = {
            "apikey": service_role_key,
            "Authorization": f"Bearer {service_role_key}",
            "Content-Type": "application/json",
        }
        self.session = InstrumentedSupabaseSession()

    def select_one(self, table, **filters):
        rows = self.select(table, limit=1, **filters)
        return rows[0] if rows else None

    def select(self, table, limit=None, order=None, offset=None, columns=None, raw_filters=None, with_total=False, **filters):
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
            headers={**self.headers, "Prefer": "count=exact"} if with_total else self.headers,
            params=params,
            timeout=30,
        )
        response.raise_for_status()
        rows = response.json()
        if with_total:
            total = response.headers.get("Content-Range", "").rsplit("/", 1)[-1]
            return rows, int(total) if total.isdigit() else None
        return rows

    def count_exact(self, table, *, columns="id", raw_filters=None, **filters):
        self._validate_table(table)
        response = self.session.head(
            f"{self.base_url}/{table}",
            headers={**self.headers, "Prefer": "count=exact"},
            params={**self._eq_filters(filters), **(raw_filters or {}), "select": columns, "limit": "1"},
            timeout=30,
        )
        response.raise_for_status()
        # Content-Range includes the unpaginated total even with limit=1.
        return int(response.headers["Content-Range"].rsplit("/", 1)[1])

    def iter_created_range(self, table, user_id, start, end, *, columns, batch_size=500):
        if table not in ("ratings", "favorites"):
            raise ValueError("Unsupported table for monthly history")
        filters = {"and": f"(created_at.gte.{start.isoformat()},created_at.lt.{end.isoformat()})"}
        for rows, _ in self.created_pages(
            table, columns=columns, user_id=str(user_id), batch_size=batch_size, raw_filters=filters,
        ):
            yield from rows

    def created_pages(self, table, *, columns, batch_size=500, limit=None, raw_filters=None,
                      count_first=False, **criteria):
        filters = dict(raw_filters or {})
        total = None
        while limit is None or limit > 0:
            rows = self.select(
                table, columns=columns, with_total=count_first, limit=batch_size if limit is None else min(batch_size, limit),
                order="created_at.desc,id.desc", raw_filters=dict(filters), **criteria,
            )
            if count_first:
                rows, total = rows
                count_first = False
                if total is not None:
                    limit = total if limit is None else min(total, limit)
            if not rows:
                break
            yield rows, total
            if limit is not None:
                limit -= len(rows)
                if limit <= 0:
                    break
            # Continue until empty, even if the server caps pages below batch_size.
            last = rows[-1]
            created, row_id = last["created_at"], last["id"]
            filters["or"] = f"(created_at.lt.{created},and(created_at.eq.{created},id.lt.{row_id}))"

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

    def upsert_many(self, table, payloads, *, on_conflict, returning=False, ignore_duplicates=False):
        self._validate_table(table)
        if not payloads:
            return []
        mode = "ignore-duplicates" if ignore_duplicates else "merge-duplicates"
        prefer = f"resolution={mode}"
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

    def delete(self, table, *, returning=False, **filters):
        self._validate_table(table)
        response = self.session.delete(
            f"{self.base_url}/{table}",
            headers={**self.headers, "Prefer": "return=representation"} if returning else self.headers,
            params=self._eq_filters(filters),
            timeout=30,
        )
        response.raise_for_status()
        return response.json() if returning else response.text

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
        response = self.session.head(
            f"{self.base_url}/{table}",
            headers={**self.headers, "Prefer": "count=exact"},
            params=self._eq_filters(filters),
            timeout=30,
        )
        response.raise_for_status()
        return int(response.headers["Content-Range"].rsplit("/", 1)[1])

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

    def upload_storage_stream(self, bucket, path, file_stream, content_type, size):
        storage_url = f"{self.base_url.replace('/rest/v1', '')}/storage/v1/object/{bucket}/{path}"
        response = self.session.post(
            storage_url,
            headers={
                "apikey": self.headers["apikey"],
                "Authorization": self.headers["Authorization"],
                "Content-Type": content_type,
                "Content-Length": str(size),
            },
            data=file_stream,
            timeout=120,
        )
        response.raise_for_status()
        return response.json()

    def download_storage_stream(self, bucket, path, max_bytes):
        storage_url = f"{self.base_url.replace('/rest/v1', '')}/storage/v1/object/{bucket}/{path}"
        response = self.session.get(
            storage_url,
            headers={"apikey": self.headers["apikey"], "Authorization": self.headers["Authorization"]},
            stream=True,
            timeout=120,
        )
        result = tempfile.SpooledTemporaryFile(max_size=1024 * 1024)
        try:
            with response:
                response.raise_for_status()
                size = 0
                for chunk in response.iter_content(chunk_size=64 * 1024):
                    size += len(chunk)
                    if size > max_bytes:
                        raise ValueError("El historial de Spotify es demasiado grande.")
                    result.write(chunk)
            result.seek(0)
            return result
        except Exception:
            result.close()
            raise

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

    def list_storage(self, bucket, prefix="", offset=0, limit=100):
        response = self.session.post(
            f"{self.base_url.replace('/rest/v1', '')}/storage/v1/object/list/{bucket}",
            headers=self.headers,
            json={"prefix": prefix, "limit": limit, "offset": offset,
                  "sortBy": {"column": "name", "order": "asc"}},
            timeout=30,
        )
        response.raise_for_status()
        return response.json()

    def public_storage_url(self, bucket, path):
        return f"{self.public_url}/storage/v1/object/public/{bucket}/{path}"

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
        # PostgREST may respond with 204 and no body for void-returning RPCs.
        return response.json() if response.content else None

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

    return SupabaseRestClient(url, service_role_key, app.config.get("SUPABASE_PUBLIC_URL"))
