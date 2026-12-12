import importlib
import os
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import UUID, uuid4

from src.blueprints.community_rules import RULES_VERSION
from src.repositories.supabase.comments_repository import SupabaseCommentsRepository
from src.utils.timestamp_cursor import parse_timestamp_cursor


os.environ.setdefault("JWT_SECRET_KEY", "test-jwt-secret")
os.environ.setdefault("SECRET_KEY", "test-secret")
os.environ.setdefault("SUPABASE_URL", "https://example.supabase.co")
os.environ.setdefault("SUPABASE_SERVICE_ROLE_KEY", "test-service-role-key")


class FakeCache:
    def __init__(self):
        self.values = {}

    def get(self, key):
        return self.values.get(key)

    def set(self, key, value, ttl=None):
        self.values[key] = value

    def delete(self, key):
        self.values.pop(key, None)

    def delete_prefix(self, prefix):
        for key in list(self.values):
            if key.startswith(prefix):
                self.values.pop(key, None)

    def increment(self, key, ttl=None):
        self.values[key] = int(self.values.get(key, 0)) + 1
        return self.values[key]

    def clear(self):
        self.values.clear()


class FakeCommentsRepository:
    def __init__(self):
        self.comments = {}
        self.reports = []
        self._next_id = 1

    def _row(self, comment):
        row = dict(comment)
        row["id"] = row.get("id") or f"comment-{self._next_id}"
        self._next_id += 1
        row.setdefault("_id", row["id"])
        row.setdefault("liked_by", [])
        row.setdefault("likes", 0)
        row["timestamp"] = row.get("timestamp") or datetime.now(timezone.utc)
        return row

    def create(self, comment):
        row = self._row(comment)
        self.comments[row["id"]] = row
        return row

    def find_by_id(self, comment_id):
        return self.comments.get(str(comment_id))

    def find_for_entity(self, comment_id, entity_type, entity_id, *, root_only=False, include_parent=False):
        c = self.comments.get(str(comment_id))
        if c and root_only and c.get("parent_id"):
            return None
        if c and c["entity_type"] == entity_type and c["entity_id"] == str(entity_id):
            return dict(c)
        return None

    def set_review_title(self, comment_id, entity_type, entity_id, user_id, title):
        row = self.find_for_entity(comment_id, entity_type, entity_id, root_only=True)
        if not row or row["user_id"] != str(user_id):
            return False
        self.comments[str(comment_id)]["review_title"] = title
        return True

    def delete_by_id(self, comment_id):
        self.comments.pop(str(comment_id), None)

    def list_for_entity(self, entity_type, entity_id, skip, limit, excluded_user_ids=None):
        excluded = set(str(u) for u in (excluded_user_ids or []))
        rows = [
            c for c in self.comments.values()
            if c["entity_type"] == entity_type
            and c["entity_id"] == str(entity_id)
            and str(c["user_id"]) not in excluded
            and "parent_id" not in c
        ]
        return self._page(rows, reverse=True)[skip:skip + limit]

    def list_for_entity_cursor(self, entity_type, entity_id, cursor=None, limit=10, excluded_user_ids=None):
        excluded = set(str(u) for u in (excluded_user_ids or []))
        rows = [
            c for c in self.comments.values()
            if c["entity_type"] == entity_type
            and c["entity_id"] == str(entity_id)
            and str(c["user_id"]) not in excluded
            and "parent_id" not in c
        ]
        return self._page(rows, cursor=cursor, reverse=True)[:limit]

    def list_replies(self, parent_id, cursor=None, limit=10, excluded_user_ids=None):
        excluded = set(str(u) for u in (excluded_user_ids or []))
        rows = [
            c for c in self.comments.values()
            if c.get("parent_id") == str(parent_id)
            and str(c["user_id"]) not in excluded
        ]
        return self._page(rows, cursor=cursor, reverse=False)[:limit]

    @staticmethod
    def _page(rows, cursor=None, *, reverse):
        def key(row):
            timestamp = row["timestamp"]
            return (datetime.fromisoformat(timestamp) if isinstance(timestamp, str) else timestamp), row["_id"]
        if cursor:
            stamp, row_id = parse_timestamp_cursor(cursor)
            bound = (datetime.fromisoformat(stamp), row_id) if row_id else (datetime.fromisoformat(stamp),)
            rows = [
                row for row in rows
                if (key(row)[:len(bound)] < bound if reverse else key(row)[:len(bound)] > bound)
            ]
        return sorted((dict(row) for row in rows), key=key, reverse=reverse)

    def count_for_entity(self, entity_type, entity_id, excluded_user_ids=None):
        excluded = set(str(u) for u in (excluded_user_ids or []))
        return sum(
            1 for c in self.comments.values()
            if c["entity_type"] == entity_type
            and c["entity_id"] == str(entity_id)
            and str(c["user_id"]) not in excluded
            and "parent_id" not in c
        )

    def reply_counts(self, comment_ids):
        result = {str(cid): 0 for cid in comment_ids}
        for c in self.comments.values():
            pid = c.get("parent_id")
            if pid and str(pid) in result:
                result[str(pid)] += 1
        return result

    def report(self, comment_id, reporter_id, reason=None):
        self.reports.append({"comment_id": str(comment_id), "reporter_id": str(reporter_id), "reason": reason})
        return {"id": "report-1"}

    def set_like(self, comment_id, user_id, liked):
        comment = self.comments[str(comment_id)]
        liked_by = comment["liked_by"]
        if liked == (user_id in liked_by):
            return False
        if liked:
            liked_by.append(user_id)
        else:
            liked_by.remove(user_id)
        comment["likes"] = len(liked_by)
        return True


class FakeRatingsRepository:
    def __init__(self):
        self.ratings = {}

    def find_user_rating(self, entity_type, entity_id, user_id):
        return self.ratings.get((entity_type, str(entity_id), str(user_id)))

    def for_authors(self, entity_type, entity_id, author_ids):
        return {
            uid: r["rating"]
            for (et, eid, uid), r in self.ratings.items()
            if et == entity_type and eid == str(entity_id) and uid in author_ids
        }


class FakeNotificationsRepository:
    def __init__(self):
        self.notifications = []

    def create(self, recipient_id, actor_id, ntype, **kwargs):
        self.notifications.append({"recipient_id": str(recipient_id), "actor_id": str(actor_id), "type": ntype, "metadata": kwargs.get("metadata")})
        return {"id": "notif-1"}


class FakeUsersRepository:
    def blocked_pair(self, first, second):
        return False

    def __init__(self):
        self.users = {
            "user-1": {"_id": "user-1", "id": "user-1", "email": "alice@example.com", "username": "Alice", "profile_picture": ""},
            "user-2": {"_id": "user-2", "id": "user-2", "email": "bob@example.com", "username": "Bob", "profile_picture": ""},
        }

        for user in self.users.values():
            user["community_rules_version"] = RULES_VERSION

    def find_basic_by_email(self, email):
        return next((u for u in self.users.values() if u["email"] == email), None)

    def find_by_email(self, email):
        return self.find_basic_by_email(email)

    def find_basic_by_identity(self, identity):
        if "@" in str(identity):
            return self.find_basic_by_email(identity)
        return self.users.get(str(identity))

    def find_by_identity(self, identity):
        return self.find_basic_by_identity(identity)

    def get_profile_entity_id(self, user_id):
        return str(user_id) if str(user_id) in self.users else None

    def blocked_user_ids(self, user_id, **kwargs):
        return set()


class CommentsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app_module = importlib.import_module("src.app")
        cls.app_module.app.config["TESTING"] = True

    def setUp(self):
        self.users = FakeUsersRepository()
        self.comments = FakeCommentsRepository()
        self.ratings = FakeRatingsRepository()
        self.notifications = FakeNotificationsRepository()
        self.cache = FakeCache()
        self.repos = SimpleNamespace(
            users=self.users,
            comments=self.comments,
            ratings=self.ratings,
            notifications=self.notifications,
        )
        self.app = self.app_module.create_app({"TESTING": True}, repos=self.repos, cache=self.cache)
        self.client = self.app.test_client()
        with self.app.app_context():
            self.alice_token = self.app_module.create_access_token(identity="alice@example.com")
            self.bob_token = self.app_module.create_access_token(identity="bob@example.com")

    def auth_headers(self, token):
        return {"Authorization": f"Bearer {token}"}

    def test_comment_creation_survives_cache_invalidation_failure(self):
        from redis.exceptions import ConnectionError as RedisConnectionError

        with patch.object(self.cache, "delete_prefix", side_effect=RedisConnectionError("Redis down")):
            response = self.client.post(
                "/song/song-1/comments",
                headers=self.auth_headers(self.alice_token),
                json={"comment_text": "Saved once", "review_title": "Review saved"},
            )
        self.assertEqual(response.status_code, 201)
        self.assertEqual(response.json["comment"]["comment_text"], "Saved once")

    def test_create_comment(self):
        response = self.client.post(
            "/song/song-1/comments",
            headers=self.auth_headers(self.alice_token),
            json={"comment_text": "Great song!", "review_title": "Great song", "name": "Test Song", "artist": "Test Artist"},
        )
        self.assertEqual(response.status_code, 201)
        data = response.get_json()
        self.assertEqual(data["comment"]["comment_text"], "Great song!")
        self.assertEqual(data["comment"]["reply_count"], 0)

    def test_review_title_is_required_for_updates_and_only_owner_can_edit(self):
        path = "/song/song-title/comments"
        alice = self.auth_headers(self.alice_token)
        bob = self.auth_headers(self.bob_token)
        review_id = str(uuid4())
        with patch.object(self.comments, "create", side_effect=lambda comment: FakeCommentsRepository.create(
            self.comments, {**comment, "id": review_id}
        )):
            created = self.client.post(path, headers=alice, json={
                "comment_text": "El cuerpo de la reseña", "review_title": "  Buen disco  ",
            })
        self.assertEqual(created.status_code, 201)
        self.assertEqual(created.json["comment"]["review_title"], "Buen disco")

        url = f"{path}/{review_id}"
        self.assertEqual(self.client.patch(url, headers=bob, json={"review_title": "Ajeno"}).status_code, 404)
        self.assertEqual(self.client.patch(url, headers=alice, json={}).status_code, 400)
        saved = self.client.patch(url, headers=alice, json={"review_title": "  Otro título  "})
        self.assertEqual(saved.status_code, 200)
        self.assertEqual(saved.json["review_title"], "Otro título")
        self.assertEqual(self.client.get(url, headers=alice).json["comment"]["comment_text"], "El cuerpo de la reseña")
        for value in ("", "  ", None, "x" * 81):
            with self.subTest(value=value):
                result = self.client.patch(url, headers=alice, json={"review_title": value})
                self.assertEqual(result.status_code, 400)
                self.assertIn("review_title", result.json["errors"])
        self.assertEqual(self.client.get(url, headers=alice).json["comment"]["review_title"], "Otro título")

    def test_root_reviews_require_a_title_but_profile_comments_do_not(self):
        alice = self.auth_headers(self.alice_token)
        for entity in ("song", "album", "artist"):
            path = f"/{entity}/title-test/comments"
            for payload in ({}, {"review_title": ""}, {"review_title": "  "}, {"review_title": None}):
                with self.subTest(entity=entity, payload=payload):
                    invalid = self.client.post(path, headers=alice, json={"comment_text": "Texto", **payload})
                    self.assertEqual(invalid.status_code, 400)
                    self.assertIn("review_title", invalid.json["errors"])
            valid = self.client.post(path, headers=alice, json={"comment_text": "Texto", "review_title": "x" * 80})
            self.assertEqual(valid.status_code, 201)
        profile = self.client.post("/profile/user-2/comments", headers=alice, json={"comment_text": "Comentario"})
        self.assertEqual(profile.status_code, 201)

    def test_legacy_review_without_title_remains_visible_and_can_add_one(self):
        alice = self.auth_headers(self.alice_token)
        review_id = str(uuid4())
        self.comments.create({
            "id": review_id, "entity_type": "artist", "entity_id": "legacy", "user_id": "user-1",
            "comment_text": "Reseña anterior", "review_title": None,
        })
        path = f"/artist/legacy/comments/{review_id}"
        self.assertEqual(self.client.get(path, headers=alice).json["comment"]["comment_text"], "Reseña anterior")
        updated = self.client.patch(path, headers=alice, json={"review_title": "Título agregado"})
        self.assertEqual(updated.status_code, 200)
        self.assertEqual(updated.json["review_title"], "Título agregado")

    def test_review_title_rejects_replies_and_oversized_titles(self):
        path = "/album/album-title/comments"
        alice = self.auth_headers(self.alice_token)
        for payload in ({"review_title": "Título", "parent_id": "reply"}, {"review_title": "x" * 81}):
            with self.subTest(payload=payload):
                response = self.client.post(path, headers=alice, json={"comment_text": "Texto", **payload})
                self.assertEqual(response.status_code, 400)
        self.assertFalse(self.comments.comments)

    def test_create_reply_creates_notification(self):
        parent = self.client.post(
            "/song/song-1/comments",
            headers=self.auth_headers(self.alice_token),
            json={"comment_text": "Parent comment", "review_title": "Parent review"},
        )
        parent_id = parent.get_json()["comment"]["_id"]

        response = self.client.post(
            "/song/song-1/comments",
            headers=self.auth_headers(self.bob_token),
            json={"comment_text": "Nice reply!", "parent_id": parent_id},
        )
        self.assertEqual(response.status_code, 201)
        self.assertEqual(len(self.notifications.notifications), 1)
        self.assertEqual(self.notifications.notifications[0]["type"], "reply")
        self.assertEqual(self.notifications.notifications[0]["metadata"]["rootCommentId"], parent_id)
        self.assertEqual(self.notifications.notifications[0]["metadata"]["parentCommentId"], parent_id)

    def test_reply_like_notification_preserves_reply_id_and_resolves_known_root(self):
        root_url = "/song/song-test/comments"
        alice = self.auth_headers(self.alice_token)
        bob = self.auth_headers(self.bob_token)
        root = self.client.post(root_url, headers=alice, json={"comment_text": "root", "review_title": "Root review"}).json["comment"]["_id"]
        reply = self.client.post(root_url, headers=alice, json={
            "comment_text": "reply", "parent_id": root,
        }).json["comment"]["_id"]
        result = self.client.put(f"{root_url}/{reply}/like", headers=bob, json={"liked": True})
        self.assertEqual(result.status_code, 200)
        self.assertEqual(self.notifications.notifications[-1]["metadata"], {
            "commentId": reply, "rootCommentId": root,
        })

    def test_repository_counts_blocked_root_page_without_loading_a_capped_list(self):
        client = MagicMock()
        client.count_exact.return_value = 1001
        repo = SupabaseCommentsRepository(client)
        blocked = str(UUID(int=123))
        self.assertEqual(repo.count_for_entity("song", "track", {blocked}), 1001)
        client.count_exact.assert_called_once_with(
            "comments", entity_type="song", entity_id="track", parent_id="is.null",
            raw_filters={"user_id": f"not.in.({blocked})"},
        )
        client.select.assert_not_called()
        client.rpc.assert_not_called()

    def test_roots_and_replies_make_progress_at_identical_timestamps(self):
        stamp = datetime(2026, 11, 1, tzinfo=timezone.utc)
        older = datetime(2026, 10, 31, tzinfo=timezone.utc)
        newer = datetime(2026, 11, 2, tzinfo=timezone.utc)
        def create(index, timestamp, *, user="user-1", parent=None):
            self.comments.create({
                "_id": str(UUID(int=index)), "id": str(UUID(int=index)), "entity_type": "song",
                "entity_id": "keyset-example", "user_id": user, "comment_text": str(index),
                "timestamp": timestamp, **({"parent_id": parent} if parent else {}),
            })

        for i in range(1, 5):
            create(i, stamp)
        create(5, older)
        create(6, newer, user="user-2")
        parent = str(UUID(int=4))
        for i in range(11, 15):
            create(i, stamp, parent=parent)
        create(15, newer, parent=parent)
        create(16, older, user="user-2", parent=parent)
        headers = self.auth_headers(self.alice_token)
        root_path = "/song/keyset-example/comments"

        # Prime first page before blocking Bob; the blocked-set cache key changes.
        response = self.client.get(root_path, query_string={"limit": 2}, headers=headers)
        self.assertEqual(response.json["comments"][0]["comment_text"], "6")
        with patch.object(self.users, "blocked_user_ids", return_value={"user-2"}):
            for path, key, expected, continued in (
                (root_path, "comments", ["4", "3", "2", "1", "5"], ["5"]),
                (f"{root_path}/{parent}/replies", "replies", ["11", "12", "13", "14", "15"], ["15"]),
            ):
                cursor = None
                collected = []
                for page_index in range(3):
                    params = {"limit": 2, **({"cursor": cursor} if cursor else {})}
                    response = self.client.get(path, query_string=params, headers=headers)
                    self.assertEqual(response.status_code, 200)
                    collected += [row["comment_text"] for row in response.json[key]]
                    self.assertEqual(len(response.json[key]), 2 if page_index < 2 else 1)
                    self.assertEqual(response.json["hasMore"], page_index < 2)
                    cursor = response.json["nextCursor"]
                    if cursor:
                        self.assertTrue(cursor.startswith("v2:"))
                    if key == "comments":
                        self.assertEqual(cursor, response.json["pagination"]["nextCursor"])
                self.assertEqual(collected, expected)
                for legacy in (stamp.isoformat(), "Sun, 01 Nov 2026 00:00:00 GMT"):
                    response = self.client.get(path, query_string={"limit": 2, "cursor": legacy}, headers=headers)
                    self.assertEqual([row["comment_text"] for row in response.json[key]], continued)
                response = self.client.get(path, query_string={"cursor": "v2:not-a-timestamp|bad"}, headers=headers)
                self.assertEqual(response.status_code, 400)
                self.assertEqual(response.json["code"], "invalid_cursor")

    def test_list_comments(self):
        self.client.post(
            "/song/song-1/comments",
            headers=self.auth_headers(self.alice_token),
            json={"comment_text": "First comment", "review_title": "First review"},
        )
        self.client.post(
            "/song/song-1/comments",
            headers=self.auth_headers(self.bob_token),
            json={"comment_text": "Second comment", "review_title": "Second review"},
        )

        response = self.client.get(
            "/song/song-1/comments",
            headers=self.auth_headers(self.alice_token),
        )
        self.assertEqual(response.status_code, 200)
        data = response.get_json()
        self.assertEqual(len(data["comments"]), 2)

    def test_open_review_directly_respects_entity_roots_and_blocks(self):
        review_id, reply_id = str(uuid4()), str(uuid4())
        data = {"entity_type": "album", "entity_id": "album-1", "user_id": "user-2", "comment_text": "Great album"}
        self.comments.create({**data, "id": review_id})
        self.comments.create({**data, "id": reply_id, "parent_id": review_id})
        self.ratings.ratings[("album", "album-1", "user-2")] = {"rating": 9}
        headers = self.auth_headers(self.alice_token)
        url = f"/album/album-1/comments/{review_id}"

        response = self.client.get(url, headers=headers)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json["comment"]["_id"], review_id)
        self.assertEqual(response.json["comment"]["author_rating"], 9)
        self.assertEqual(response.json["comment"]["reply_count"], 1)
        self.assertEqual(self.client.get(url).status_code, 401)
        self.assertEqual(self.client.get(f"/album/album-2/comments/{review_id}", headers=headers).status_code, 404)
        self.assertEqual(self.client.get(f"/album/album-1/comments/{reply_id}", headers=headers).status_code, 404)
        with patch.object(self.users, "blocked_user_ids", return_value={"user-2"}):
            self.assertEqual(self.client.get(url, headers=headers).status_code, 404)

    def test_delete_comment_by_author(self):
        created = self.client.post(
            "/song/song-1/comments",
            headers=self.auth_headers(self.alice_token),
            json={"comment_text": "To be deleted", "review_title": "To be deleted"},
        )
        comment_id = created.get_json()["comment"]["_id"]

        response = self.client.delete(
            f"/song/song-1/comments/{comment_id}",
            headers=self.auth_headers(self.alice_token),
        )
        self.assertEqual(response.status_code, 200)
        self.assertIsNone(self.comments.find_by_id(comment_id))

    def test_delete_comment_forbidden_for_non_author(self):
        created = self.client.post(
            "/song/song-1/comments",
            headers=self.auth_headers(self.alice_token),
            json={"comment_text": "Alice's comment", "review_title": "Alice review"},
        )
        comment_id = created.get_json()["comment"]["_id"]

        response = self.client.delete(
            f"/song/song-1/comments/{comment_id}",
            headers=self.auth_headers(self.bob_token),
        )
        self.assertEqual(response.status_code, 403)

    def test_like_and_unlike_comment(self):
        created = self.client.post(
            "/song/song-1/comments",
            headers=self.auth_headers(self.alice_token),
            json={"comment_text": "Likeable comment", "review_title": "Likeable review"},
        )
        comment_id = created.get_json()["comment"]["_id"]

        like_response = self.client.post(
            f"/song/song-1/comments/{comment_id}/like",
            headers=self.auth_headers(self.bob_token),
        )
        self.assertEqual(like_response.status_code, 200)
        self.assertTrue(like_response.get_json()["liked"])

        unlike_response = self.client.post(
            f"/song/song-1/comments/{comment_id}/like",
            headers=self.auth_headers(self.bob_token),
        )
        self.assertEqual(unlike_response.status_code, 200)
        self.assertFalse(unlike_response.get_json()["liked"])

    def test_explicit_like_retries_preserve_state_and_notify_once(self):
        from src.utils.cache import mobile_entity_public_cache_key

        created = self.client.post(
            "/song/song-1/comments",
            headers=self.auth_headers(self.alice_token),
            json={"comment_text": "Likeable comment", "review_title": "Likeable review"},
        )
        comment_id = created.get_json()["comment"]["_id"]
        path = f"/song/song-1/comments/{comment_id}/like"
        headers = self.auth_headers(self.bob_token)
        comments_key = "comments:song:song-1:viewer"
        public_key = mobile_entity_public_cache_key("song", "song-1")
        other_key = "comments:song:song-2:viewer"
        for key in (comments_key, public_key, other_key):
            self.cache.set(key, "cached")

        for liked in (True, True, False, False):
            response = self.client.put(path, headers=headers, json={"liked": liked})
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.get_json()["liked"], liked)
            self.assertEqual(response.get_json()["comment"]["likes"], int(liked))

        self.assertEqual([row["type"] for row in self.notifications.notifications], ["comment_like"])
        self.assertEqual(self.notifications.notifications[0]["metadata"]["rootCommentId"], comment_id)
        self.assertIsNone(self.cache.get(comments_key))
        self.assertEqual(self.cache.get(public_key), "cached")
        self.assertEqual(self.cache.get(other_key), "cached")

        response = self.client.put(path, headers=headers, json={"liked": "true"})
        self.assertEqual(response.status_code, 400)
        self.assertEqual(self.client.put(path, headers=headers, json={}).status_code, 400)

    def test_comment_count_invalidation_targets_the_current_entity(self):
        from src.utils.cache import mobile_entity_public_cache_key

        key = mobile_entity_public_cache_key("song", "song-1")
        other_key = mobile_entity_public_cache_key("song", "song-2")
        self.cache.set(key, "cached count")
        self.cache.set(other_key, "other count")
        headers = self.auth_headers(self.alice_token)
        response = self.client.post("/song/song-1/comments", headers=headers, json={"comment_text": "New comment", "review_title": "New review"})
        self.assertEqual(response.status_code, 201)
        self.assertIsNone(self.cache.get(key))
        self.assertEqual(self.cache.get(other_key), "other count")

        self.cache.set(key, "updated count")
        comment_id = response.get_json()["comment"]["_id"]
        response = self.client.delete(f"/song/song-1/comments/{comment_id}", headers=headers)
        self.assertEqual(response.status_code, 200)
        self.assertIsNone(self.cache.get(key))
        self.assertEqual(self.cache.get(other_key), "other count")

    def test_cannot_report_own_comment(self):
        created = self.client.post(
            "/song/song-1/comments",
            headers=self.auth_headers(self.alice_token),
            json={"comment_text": "My comment", "review_title": "My review"},
        )
        comment_id = created.get_json()["comment"]["_id"]

        response = self.client.post(
            f"/song/song-1/comments/{comment_id}/report",
            headers=self.auth_headers(self.alice_token),
            json={"reason": "spam"},
        )
        self.assertEqual(response.status_code, 400)

    def test_report_comment_by_other_user(self):
        created = self.client.post(
            "/song/song-1/comments",
            headers=self.auth_headers(self.alice_token),
            json={"comment_text": "Reportable", "review_title": "A review"},
        )
        comment_id = created.get_json()["comment"]["_id"]

        response = self.client.post(
            f"/song/song-1/comments/{comment_id}/report",
            headers=self.auth_headers(self.bob_token),
            json={"reason": "spam"},
        )
        self.assertEqual(response.status_code, 201)
        self.assertEqual(len(self.comments.reports), 1)


if __name__ == "__main__":
    unittest.main()
