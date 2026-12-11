"""Run with SONGBOX_DELETION_QA=isolated on a disposable migrated instance."""
import os
import secrets
import unittest
from unittest.mock import patch

from requests import Timeout


@unittest.skipUnless(os.getenv("SONGBOX_DELETION_QA") == "isolated", "requires disposable database")
class AccountDeletionIntegration(unittest.TestCase):
    def test_native_and_web_deletion(self):
        from src.app import app
        http = app.test_client()
        db = app.extensions["supabase"]
        cache = app.extensions["cache"]
        song = "qa-" + secrets.token_hex(6)
        password = secrets.token_hex(16)

        def create_account():
            name = "qa_" + secrets.token_hex(5)
            email = name + "@example.invalid"
            response = http.post("/register", json=dict(username=name, email=email, password=password))
            self.assertEqual(response.status_code, 201, response.json)
            return name, email, {"Authorization": "Bearer " + response.json["jwt"]}

        def rank(headers):
            return next((r for r in http.get("/charts/top_rated?entityType=song", headers=headers).json["items"]
                         if r["entityId"] == song), None)

        survivor, _, viewer = create_account()
        entity = dict(entityType="song", entityId=song)
        self.assertEqual(http.post("/rate_entity", headers=viewer,json={**entity,"rating":5}).status_code, 201)
        for via_web in (False, True):
            name, email, auth = create_account()
            uid = db.select_one("app_users", username=name)["id"]
            second = http.post("/login", json=dict(email=email,password=password)).json["jwt"]
            review_path = f"/song/{song}/comments"
            version = http.get("/community-rules", headers=auth).json["version"]
            self.assertEqual(http.put("/community-rules/accept", headers=auth, json={"version": version}).status_code, 200)
            self.assertEqual(http.post(review_path, headers=auth, json={"comment_text":"Mi reseña","review_title":"Mi título"}).status_code, 201)
            self.assertEqual(http.post("/rate_entity", headers=auth,json={**entity,"rating":9}).status_code, 201)
            self.assertEqual(http.post("/add_favorite", headers=auth,json=entity).status_code, 200)
            path = f"/public_profile/{name}"
            self.assertTrue(http.get(path).json["favorites"])
            self.assertTrue(http.get(review_path, headers=viewer).json["comments"])
            self.assertEqual(rank(viewer)["ratingCount"], 2)
            avatar = "user_" + secrets.token_hex(16) + ".png"
            db.update("app_users", {"id": uid}, {"profile_picture": db.public_storage_url("profile-pictures", avatar)})
            with patch.object(db, "list_storage", side_effect=[Timeout()] if via_web else [[]]), patch.object(db, "delete_storage") as delete_object:
                if via_web:
                    form = http.get("/account/delete")
                    self.assertIn(b'<form', form.data)
                    with http.session_transaction() as session:
                        csrf = session["delete_csrf"]
                    data = dict(email=email,password=password,confirm="yes")
                    self.assertEqual(http.post("/account/delete",data=data).status_code, 400)
                    self.assertEqual(http.post("/account/delete",data={**data,"csrf":csrf,"password":"incorrecta"}).status_code, 403)
                    self.assertEqual(http.get(path).status_code, 200)
                    result = http.post("/account/delete", data={**data,"csrf":csrf})
                    self.assertEqual(result.status_code, 200)
                    self.assertIn(b'Cuenta eliminada', result.data)
                else:
                    self.assertEqual(http.delete("/account",headers=auth,json={"password":password}).status_code, 400)
                    self.assertEqual(http.delete("/account",headers=auth,json={"password":"incorrecta","confirm":True}).status_code, 403)
                    self.assertEqual(http.get(path).status_code, 200)
                    self.assertEqual(http.delete("/account",headers=auth,json={"password":password,"confirm":True}).status_code, 200)
                delete_object.assert_called_with("profile-pictures", avatar)
            if via_web:
                self.assertIsNotNone(db.select_one("account_deletion_cleanup", user_id=uid))
                archive = secrets.token_hex(16)
                with patch.object(db, "list_storage", side_effect=[[{"name": archive}], []]), patch.object(db, "delete_storage") as remove:
                    result = app.test_cli_runner().invoke(args=["retry-account-cleanup"])
                    self.assertEqual(result.exit_code, 0, result.output)
                    remove.assert_called_with(app.config["SPOTIFY_IMPORT_BUCKET"], f"{uid}/{archive}")
            self.assertEqual(http.get(path).status_code, 404)
            self.assertEqual(http.get(review_path, headers=viewer).json["comments"], [])
            self.assertEqual((rank(viewer)["ratingCount"],rank(viewer)["averageRating"]), (1, 5))
            self.assertEqual(http.get(f"/public_profile/{survivor}").status_code, 200)
            for table in ("comments","ratings","favorites","account_deletion_cleanup"):
                self.assertIsNone(db.select_one(table, user_id=uid))
            self.assertEqual(http.get("/me",headers=auth).status_code,401)
            cache.delete(f"session_subject:{uid}")
            self.assertEqual(http.get("/me",headers={"Authorization":"Bearer "+second}).status_code,401)
            self.assertEqual(http.post("/login",json=dict(email=email,password=password)).status_code,401)
