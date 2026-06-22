import importlib
import os
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace


os.environ.setdefault("JWT_SECRET_KEY", "test-jwt-secret")
os.environ.setdefault("SECRET_KEY", "test-secret")
os.environ.setdefault("SUPABASE_URL", "https://example.supabase.co")
os.environ.setdefault("SUPABASE_SERVICE_ROLE_KEY", "test-service-role-key")
os.environ.setdefault("CREATE_DB_INDEXES", "false")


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

    def find_for_entity(self, comment_id, entity_type, entity_id):
        c = self.comments.get(str(comment_id))
        if c and c["entity_type"] == entity_type and c["entity_id"] == str(entity_id):
            return c
        return None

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
        return sorted(rows, key=lambda c: c["timestamp"], reverse=True)[skip:skip + limit]

    def list_for_entity_cursor(self, entity_type, entity_id, cursor=None, limit=10, excluded_user_ids=None):
        excluded = set(str(u) for u in (excluded_user_ids or []))
        rows = [
            c for c in self.comments.values()
            if c["entity_type"] == entity_type
            and c["entity_id"] == str(entity_id)
            and str(c["user_id"]) not in excluded
            and "parent_id" not in c
        ]
        return sorted(rows, key=lambda c: c["timestamp"], reverse=True)[:limit]

    def list_replies(self, parent_id, cursor=None, limit=10, excluded_user_ids=None):
        excluded = set(str(u) for u in (excluded_user_ids or []))
        rows = [
            c for c in self.comments.values()
            if c.get("parent_id") == str(parent_id)
            and str(c["user_id"]) not in excluded
        ]
        return sorted(rows, key=lambda c: c["timestamp"])[:limit]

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

    def update_reaction(self, comment_id, update_fields):
        c = self.comments.get(str(comment_id))
        if not c:
            return None
        add = update_fields.get("$addToSet", {})
        pull = update_fields.get("$pull", {})
        if add.get("liked_by"):
            if add["liked_by"] not in c["liked_by"]:
                c["liked_by"].append(add["liked_by"])
        if pull.get("liked_by"):
            c["liked_by"] = [u for u in c["liked_by"] if u != pull["liked_by"]]
        c["likes"] = len(c["liked_by"])
        return c


class FakeRatingsRepository:
    def __init__(self):
        self.ratings = {}

    def find_user_rating(self, entity_type, entity_id, user_id):
        return self.ratings.get((entity_type, str(entity_id), str(user_id)))

    def list_for_entity(self, entity_type, entity_id):
        return [
            {"userId": uid, "rating": r["rating"]}
            for (et, eid, uid), r in self.ratings.items()
            if et == entity_type and eid == str(entity_id)
        ]


class FakeNotificationsRepository:
    def __init__(self):
        self.notifications = []

    def create(self, recipient_id, actor_id, ntype, **kwargs):
        self.notifications.append({"recipient_id": str(recipient_id), "actor_id": str(actor_id), "type": ntype})
        return {"id": "notif-1"}


class FakeUsersRepository:
    def __init__(self):
        self.users = {
            "user-1": {"_id": "user-1", "id": "user-1", "email": "alice@example.com", "username": "Alice", "profile_picture": ""},
            "user-2": {"_id": "user-2", "id": "user-2", "email": "bob@example.com", "username": "Bob", "profile_picture": ""},
        }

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
        self.app_module.app.extensions["repositories"] = self.repos
        self.app_module.app.extensions["cache"] = self.cache
        self.client = self.app_module.app.test_client()
        with self.app_module.app.app_context():
            self.alice_token = self.app_module.create_access_token(identity="alice@example.com")
            self.bob_token = self.app_module.create_access_token(identity="bob@example.com")

    def auth_headers(self, token):
        return {"Authorization": f"Bearer {token}"}

    def test_create_comment(self):
        response = self.client.post(
            "/song/song-1/comments",
            headers=self.auth_headers(self.alice_token),
            json={"comment_text": "Great song!", "name": "Test Song", "artist": "Test Artist"},
        )
        self.assertEqual(response.status_code, 201)
        data = response.get_json()
        self.assertEqual(data["comment"]["comment_text"], "Great song!")
        self.assertEqual(data["comment"]["reply_count"], 0)

    def test_create_reply_creates_notification(self):
        parent = self.client.post(
            "/song/song-1/comments",
            headers=self.auth_headers(self.alice_token),
            json={"comment_text": "Parent comment"},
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

    def test_list_comments(self):
        self.client.post(
            "/song/song-1/comments",
            headers=self.auth_headers(self.alice_token),
            json={"comment_text": "First comment"},
        )
        self.client.post(
            "/song/song-1/comments",
            headers=self.auth_headers(self.bob_token),
            json={"comment_text": "Second comment"},
        )

        response = self.client.get(
            "/song/song-1/comments",
            headers=self.auth_headers(self.alice_token),
        )
        self.assertEqual(response.status_code, 200)
        data = response.get_json()
        self.assertEqual(len(data["comments"]), 2)

    def test_delete_comment_by_author(self):
        created = self.client.post(
            "/song/song-1/comments",
            headers=self.auth_headers(self.alice_token),
            json={"comment_text": "To be deleted"},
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
            json={"comment_text": "Alice's comment"},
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
            json={"comment_text": "Likeable comment"},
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

    def test_cannot_report_own_comment(self):
        created = self.client.post(
            "/song/song-1/comments",
            headers=self.auth_headers(self.alice_token),
            json={"comment_text": "My comment"},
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
            json={"comment_text": "Reportable"},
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
