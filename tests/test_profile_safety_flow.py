"""Run only against a disposable, migrated database."""
import os
import secrets
import unittest


@unittest.skipUnless(os.getenv("SONGBOX_PROFILE_QA") == "isolated", "requires disposable PostgreSQL and Redis")
class ProfileSafetyFlow(unittest.TestCase):
    def test_two_accounts_without_reviews(self):
        from src.app import app
        http = app.test_client()

        def account():
            name = "safety_" + secrets.token_hex(5)
            res = http.post("/register", json={"username": name, "email": name + "@example.invalid",
                                                "password": secrets.token_urlsafe(16)})
            self.assertEqual(res.status_code, 201, res.json)
            return name, res.json["user"]["id"], {"Authorization": "Bearer " + res.json["jwt"]}
        aname, aid, a = account()
        bname, bid, b = account()

        def get(path, headers=None, status=200):
            res = http.get(path, headers=headers or {})
            self.assertEqual(res.status_code, status, res.json)
            return res.json

        def social(path, headers, target, status=200):
            res = http.post(path, headers=headers, json={"profile_id": target})
            self.assertEqual(res.status_code, status, res.json)

        url = "/profiles/" + bid + "/report"
        self.assertEqual(http.post(url, json={"reason":"Suplantación"}).status_code, 401)
        self.assertEqual(http.post(url, headers=b, json={"reason":"Mi cuenta"}).status_code, 400)
        self.assertIsNone(get(f"/public_profile/{bname}/featured-review")["review"])
        self.assertEqual(get("/profile/journal?kind=review", b)["items"], [])
        for _ in range(2):
            self.assertEqual(http.post(url, headers=a, json={"reason":"Suplantación"}).status_code, 201)
        own = get("/moderation/reports", a)["reported"]
        self.assertEqual([(r["content_id"], r["status"]) for r in own], [(bid, "open")])
        self.assertEqual(get("/moderation/reports", b)["reported"], [])
        self.assertEqual(get("/blocked_users", a)["users"], [])
        for viewer, target in [(a,bid),(b,aid)]:
            social("/follow_user", viewer, target)
            get("/profile_details?profile_id="+target, viewer)
        social("/block_user", a, bid)
        social("/block_user", a, bid)
        self.assertEqual(get("/blocked_users?limit=1", a), {"users":[{"id":bid,"username":bname}], "nextCursor":None})
        self.assertEqual(get("/blocked_users", b)["users"], [])
        for viewer, target, name in [(a,bid,bname),(b,aid,aname)]:
            get("/profile_details?profile_id="+target, viewer, 404)
            get("/public_profile/"+name, viewer, 404)
            get("/public_profile/"+name+"/featured-review", viewer, 404)
            get("/profile_compatibility?profile_id="+target, viewer, 404)
            social("/follow_user", viewer, target, 403)
            self.assertNotIn(target, get("/me", viewer)["user"]["following"])
        get("/public_profile/"+bname)
        social("/unblock_user", b, aid)
        get("/profile_details?profile_id="+bid, a, 404)
        social("/block_user", b, aid)
        social("/unblock_user", a, bid)
        self.assertEqual(get("/blocked_users", a)["users"], [])
        get("/profile_details?profile_id="+bid, a, 404)
        social("/unblock_user", b, aid)
        for viewer, target in [(a,bid),(b,aid)]:
            get("/profile_details?profile_id="+target, viewer)
            self.assertNotIn(target, get("/me", viewer)["user"]["following"])
        social("/follow_user", a, bid)
        self.assertEqual(get("/moderation/reports", a)["reported"][0]["id"], own[0]["id"])
