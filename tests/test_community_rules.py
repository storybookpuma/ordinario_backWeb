"""Run only on a disposable migrated PostgreSQL/PostgREST/Redis instance."""
import os
import secrets
import unittest


@unittest.skipUnless(os.getenv("SONGBOX_RULES_QA") == "isolated", "requires disposable database and Redis")
class CommunityRulesFlow(unittest.TestCase):
    def test_read_accept_and_publish_across_sessions(self):
        from src.app import app
        http = app.test_client()
        db = app.extensions["supabase"]
        suffix = secrets.token_hex(5)
        password = secrets.token_urlsafe(20)

        def register(name):
            email = name + "@example.invalid"
            result = http.post("/register", json={"username": name, "email": email, "password": password})
            self.assertEqual(result.status_code, 201, result.json)
            return email, {"Authorization": "Bearer " + result.json["jwt"]}

        email, author = register("autor_" + suffix)
        _, reader = register("lector_" + suffix)
        rules_path = "/community-rules"
        accept_path = rules_path + "/accept"
        self.assertEqual(http.get(rules_path).status_code, 401)
        self.assertEqual(http.put(accept_path, json={}).status_code, 401)
        rules = http.get(rules_path, headers=author).json
        self.assertFalse(rules["accepted"])
        self.assertTrue(rules["sections"])
        for section in rules["sections"]:
            self.assertTrue(section["title"] and section["body"])
        self.assertEqual(http.get(rules_path, headers=author).json, rules)
        song = f"/song/qa-{suffix}/comments"
        payload = {"comment_text": "Me gustó el bajo.", "review_title": "Buen ritmo"}
        legacy = {"entityType": "song", "entityId": "qa-" + suffix, "reviewText": "Otra opinión"}
        for path, body in ((song, payload), ("/reviews", legacy)):
            denied = http.post(path, headers=author, json=body)
            self.assertEqual(denied.status_code, 428, denied.json)
            self.assertEqual(denied.json["code"], "community_rules_required")
        self.assertEqual(http.get(song, headers=reader).json["comments"], [])
        self.assertEqual(http.put(accept_path, headers=author, json={"version": "old"}).status_code, 409)
        self.assertIsNone(db.select_one("app_users", email=email)["community_rules_accepted_at"])
        version = {"version": rules["version"]}
        accepted = http.put(accept_path, headers=author, json=version)
        self.assertEqual(accepted.json, {**version, "accepted": True})
        timestamp = db.select_one("app_users", email=email)["community_rules_accepted_at"]
        self.assertIsNotNone(timestamp)
        first = http.post(song, headers=author, json=payload)
        self.assertEqual(first.status_code, 201, first.json)
        login = http.post("/login", json={"email": email, "password": password})
        session = {"Authorization": "Bearer " + login.json["jwt"]}
        self.assertTrue(http.get(rules_path, headers=session).json["accepted"])
        album = f"/album/qa-{suffix}/comments"
        second = http.post(album, headers=session, json={**payload, "review_title": "El disco completo"})
        self.assertEqual(second.status_code, 201, second.json)
        for path in (song, album):
            self.assertEqual(len(http.get(path, headers=reader).json["comments"]), 1)
        self.assertFalse(http.get(rules_path, headers=reader).json["accepted"])
        self.assertEqual(http.post(album, headers=reader, json=payload).status_code, 428)
        self.assertEqual(http.put(accept_path, headers=session, json=version).status_code, 200)
        self.assertEqual(db.select_one("app_users", email=email)["community_rules_accepted_at"], timestamp)
