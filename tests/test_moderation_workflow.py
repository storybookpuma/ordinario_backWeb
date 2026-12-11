"""Enable only on a disposable migrated PostgreSQL/PostgREST/Redis environment."""
import os
import secrets
import subprocess
import unittest
from datetime import datetime, timedelta, timezone


@unittest.skipUnless(os.getenv("SONGBOX_MODERATION_QA") == "isolated", "requires disposable database and Redis")
class ReviewModerationFlow(unittest.TestCase):
    def test_report_decisions_across_three_accounts(self):
        from src.app import app
        http = app.test_client()
        db = app.extensions["supabase"]
        suffix = secrets.token_hex(4)

        def account(role):
            name = f"{role}_{suffix}"
            response = http.post("/register", json={
                "username": name, "email": name + "@example.invalid", "password": secrets.token_urlsafe(20),
            })
            self.assertEqual(response.status_code, 201, response.json)
            return name, response.json["user"]["id"], {"Authorization": "Bearer " + response.json["jwt"]}

        author_name, author_id, author = account("autor")
        _, reporter_id, reporter = account("lector")
        _, mod_id, moderator = account("moderador")
        db.insert_one("review_moderators", {"user_id": mod_id})
        actors = [author, reporter, moderator]
        self.assertEqual(http.get("/moderation/reports").status_code, 401)

        def get(path, headers=None):
            response = http.get(path, headers=headers or {})
            self.assertEqual(response.status_code, 200, response.json)
            return response.json

        def reports(actor):
            return get("/moderation/reports", actor)

        def decide(actor, report_id, verdict):
            return http.post(f"/moderation/reports/{report_id}/decision", headers=actor, json={
                "decision": verdict, "note": "Decisión de prueba " + verdict,
            })

        def assert_visibility(comment_id, path, visible):
            for actor in actors:
                self.assertEqual(any(c["_id"] == comment_id for c in get(path, actor)["comments"]), visible)
                self.assertEqual(http.get(path + "/" + comment_id, headers=actor).status_code, 200 if visible else 404)
                self.assertEqual(any(a["commentId"] == comment_id for a in get("/activity", actor)["activities"]), visible)
            journal = get("/profile/journal?kind=review", author)
            self.assertEqual(any(row["id"] == comment_id for row in journal["items"]), visible)
            feature = get(f"/public_profile/{author_name}/featured-review")["review"]
            self.assertEqual(feature["id"] if feature else None, comment_id if visible else None)

        version = get("/community-rules", author)["version"]
        self.assertEqual(http.put("/community-rules/accept", headers=author, json={"version": version}).status_code, 200)
        test_path = f"/song/filter-{suffix}/comments"
        sample = {"review_title": "Crítica", "comment_text": "La mezcla me parece horrible."}
        for change in ({"review_title": "Eres un imbécil"}, {"comment_text": "TE VOY A MATAR"},
                       {"comment_text": "Compra seguidores"}, {"comment_text": "\u200b"}):
            blocked = http.post(test_path, headers=author, json={**sample, **change})
            self.assertEqual(blocked.status_code, 422, blocked.json)
        self.assertEqual(get(test_path, author)["comments"], [])
        legacy = {"entityId": suffix, "entityType": "song", "reviewText": "Suicídate"}
        self.assertEqual(http.post("/reviews", headers=author, json=legacy).status_code, 422)
        for expected in (201, 201, 429):
            repeated = http.post(test_path, headers=author, json=sample)
            self.assertEqual(repeated.status_code, expected, repeated.json)
        self.assertEqual(repeated.json["code"], "repeated_post")
        original = get(test_path, author)["comments"][0]["_id"]
        edit = test_path + "/" + original
        self.assertEqual(http.patch(edit, headers=author, json={"review_title": "Mátate"}).status_code, 422)
        for verdict in ("dismissed", "actioned"):
            with self.subTest(verdict=verdict):
                song = "qa-" + verdict + suffix
                path = f"/song/{song}/comments"
                res = http.post(path, headers=author, json={"review_title": verdict, "comment_text": "Texto de la reseña"})
                self.assertEqual(res.status_code, 201, res.json)
                review = res.json["comment"]["_id"]
                self.assertEqual(http.put("/profile/featured-review", headers=author, json={"reviewId": review}).status_code, 200)
                report_url = path + f"/{review}/report"
                self.assertEqual(http.post(report_url, headers=author, json={"reason": "Spam"}).status_code, 400)
                for _ in range(2):
                    self.assertEqual(http.post(report_url, headers=reporter, json={"reason": "Spam"}).status_code, 201)
                mine = reports(reporter)
                opened = [row for row in mine["reported"] if row["status"] == "open"]
                self.assertEqual(len(opened), 1)
                report_id = opened[0]["id"]
                self.assertEqual(mine["pending"], [])
                self.assertFalse(mine["canModerate"])
                self.assertEqual(reports(author)["reported"], [])
                self.assertEqual(reports(author)["removals"], [])
                pending = reports(moderator)["pending"]
                case = next(row for row in pending if row["id"] == report_id)
                self.assertEqual((case["reason"], case["body"]), ("Spam", "Texto de la reseña"))
                self.assertNotIn(reporter_id, str(case))
                for actor in (author, reporter):
                    self.assertEqual(decide(actor, report_id, verdict).status_code, 403)
                db.insert_one("review_moderators", {"user_id": reporter_id})
                try:
                    self.assertFalse(any(row["id"] == report_id for row in reports(reporter)["pending"]))
                    self.assertEqual(decide(reporter, report_id, verdict).status_code, 403)
                finally:
                    db.delete("review_moderators", user_id=reporter_id)
                self.assertEqual(http.put(path + f"/{review}/like", headers=reporter, json={"liked": True}).status_code, 200)
                self.assertTrue(any(n["metadata"].get("commentId") == review for n in get("/notifications", author)["notifications"]))
                reply_body = {"parent_id": review, "comment_text": "Una respuesta"}
                if verdict == "dismissed":
                    self.assertEqual(http.post(path, headers=reporter, json=reply_body).status_code, 428)
                    self.assertFalse(get("/community-rules", reporter)["accepted"])
                    self.assertEqual(http.put("/community-rules/accept", headers=reporter, json={"version": version}).status_code, 200)
                self.assertEqual(http.post(path, headers=reporter, json={**reply_body, "comment_text": "Mátate"}).status_code, 422)
                reply = http.post(path, headers=reporter, json=reply_body)
                self.assertEqual(reply.status_code, 201, reply.json)
                reply_id = reply.json["comment"]["_id"]
                rating = http.post("/rate_entity", headers=author, json={"entityType": "song", "entityId": song, "rating": 8})
                self.assertEqual(rating.status_code, 201, rating.json)
                assert_visibility(review, path, True)
                self.assertEqual(decide(moderator, report_id, verdict).status_code, 200)
                self.assertEqual(decide(moderator, report_id, verdict).status_code, 409)
                kept = verdict == "dismissed"
                assert_visibility(review, path, kept)
                replies = get(path + f"/{review}/replies", reporter)["replies"]
                self.assertEqual(any(row["_id"] == reply_id for row in replies), kept)
                self.assertEqual(get(f"/get_user_rating?entityType=song&entityId={song}", author)["rating"], 8)
                self.assertEqual(any(n["metadata"].get("commentId") == review for n in get("/notifications", author)["notifications"]), kept)
                self.assertFalse(any(row["id"] == report_id for row in reports(moderator)["pending"]))
                result = next(row for row in reports(reporter)["reported"] if row["id"] == report_id)
                self.assertEqual(result["status"], verdict)
                self.assertEqual(result["decision_note"], "Decisión de prueba " + verdict)
                notices = reports(author)["removals"]
                self.assertEqual(len(notices), 0 if kept else 1)
                self.assertNotIn(reporter_id, str(notices))
                stored = db.select_one("content_reports", id=report_id)
                self.assertEqual(stored["resolved_by"], mod_id)
                self.assertTrue(stored["resolved_at"])

        result = http.post(f"/profiles/{author_id}/report", headers=reporter, json={"reason": "Suplantación"})
        self.assertEqual(result.status_code, 201)
        report_id = next(row["id"] for row in reports(reporter)["reported"] if row["content_type"] == "profile")
        pending_profile = next(row for row in reports(moderator)["pendingProfiles"] if row["id"] == report_id)
        self.assertEqual(pending_profile["username"], author_name)
        decision_path = f"/moderation/profile-reports/{report_id}/decision"
        note = {"decision": "reviewed", "note": "Perfil revisado."}
        self.assertEqual(http.post(decision_path, headers=author, json=note).status_code, 403)
        self.assertEqual(http.post(decision_path, headers=moderator, json=note).status_code, 200)
        resolved = next(row for row in reports(reporter)["reported"] if row["id"] == report_id)
        self.assertEqual((resolved["status"], resolved["decision_note"]), ("reviewed", note["note"]))
        self.assertEqual(get(f"/public_profile/{author_name}")["id"], author_id)
        self.assertIsNone(reports(author)["postingSuspendedUntil"])
        self.assertIsNone(reports(reporter)["postingSuspendedUntil"])
        for duration in (1, 7):
            body = {"parent_id": original, "comment_text": f"Respuesta a revisar {duration}"}
            created = http.post(test_path, headers=author, json=body)
            self.assertEqual(created.status_code, 201, created.json)
            target = created.json["comment"]["_id"]
            report_url = f"{test_path}/{target}/report"
            self.assertEqual(http.post(report_url, headers=reporter, json={"reason": "Acoso"}).status_code, 201)
            case = next(row for row in reports(moderator)["pending"] if row["body"] == body["comment_text"])
            self.assertIsNone(reports(author)["postingSuspendedUntil"])
            self.assertEqual(decide(moderator, case["id"], "actioned").status_code, 200)
            self.assertEqual(decide(moderator, case["id"], "actioned").status_code, 409)
            until = datetime.fromisoformat(reports(author)["postingSuspendedUntil"])
            remaining = (until - datetime.now(timezone.utc)).total_seconds()
            self.assertAlmostEqual(remaining, duration * 86400, delta=10)
            for actor in (moderator, reporter):
                self.assertIsNone(reports(actor)["postingSuspendedUntil"])
                self.assertNotIn(author_id, str(reports(actor)["removals"]))
            for endpoint, payload in ((test_path, body), (test_path, sample), ("/reviews", {**legacy, "reviewText": "Otro texto"})):
                denied = http.post(endpoint, headers=author, json=payload)
                self.assertEqual(denied.status_code, 403, denied.json)
                self.assertEqual(denied.json["code"], "posting_suspended")
            self.assertEqual(http.patch(edit, headers=author, json={"review_title": "Otro título"}).status_code, 403)
            self.assertEqual(http.post(test_path, headers=reporter, json={**body, "comment_text": f"Sigo aquí {duration}"}).status_code, 201)
            self.assertTrue(get(test_path, author)["comments"])
            past = datetime.now(timezone.utc) - timedelta(seconds=1)
            db.update("app_users", {"id": author_id}, {"posting_suspended_until": past.isoformat()})
            self.assertIsNone(reports(author)["postingSuspendedUntil"])
        self.assertEqual(http.post(test_path, headers=author, json={**sample, "comment_text": "Puedo volver a publicar"}).status_code, 201)
        subprocess.run(["psql", "-Xq", "-v", "ON_ERROR_STOP=1", "-v", f"author={author_id}"],
                       input="update public.posting_strikes set decided_at = now() - interval '31 days' where author_id = :'author';",
                       text=True, check=True)
        self.assertEqual(http.post(edit + "/report", headers=reporter, json={"reason": "Spam"}).status_code, 201)
        final_case = next(row for row in reports(moderator)["pending"] if row["body"] == sample["comment_text"])
        self.assertEqual(decide(moderator, final_case["id"], "actioned").status_code, 200)
        self.assertIsNone(reports(author)["postingSuspendedUntil"])
