import os
import re
import secrets
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from email import policy
from email.parser import BytesParser
from pathlib import Path
from threading import Barrier

from src.services.password_mail import digest_token


@unittest.skipUnless(os.getenv("SONGBOX_RECOVERY_QA") == "isolated", "requires disposable database, Redis and SMTP inbox")
class PasswordRecoveryIntegration(unittest.TestCase):
    def test_email_expiration_and_single_use(self):
        from rq import SimpleWorker

        from src.app import app
        from src.utils.jobs import create_queue

        http = app.test_client()
        db = app.extensions["supabase"]
        queue = create_queue(app.config["REDIS_URL"], name="account-mail")
        spool = Path(os.environ["RECOVERY_QA_INBOX"])
        suffix = secrets.token_hex(4)
        email = f"qa_{suffix}@example.invalid"
        old, new = secrets.token_hex(12), secrets.token_hex(12)
        user = http.post("/register", json={"username": f"qa_{suffix}", "email": email, "password": old})
        self.assertEqual(user.status_code, 201)
        uid = user.json["user"]["id"]
        auth = {"Authorization": "Bearer " + user.json["jwt"]}
        self.assertEqual(http.get("/me", headers=auth).status_code, 200)

        def request_mail(address):
            return http.post("/account/password-reset", json={"email": address})

        def drain():
            SimpleWorker([queue], connection=queue.connection).work(burst=True, logging_level="WARNING")

        def inbox_tokens():
            tokens = []
            for path in sorted(spool.glob("*.eml")):
                message = BytesParser(policy=policy.default).parsebytes(path.read_bytes())
                if message["To"] == email:
                    url = re.search(r"http://[^\s]+/account/reset#([\w-]+)", message.get_content())
                    self.assertIsNotNone(url)
                    tokens.append(url[1])
            return tokens

        def change(token, password=new):
            with app.test_client() as client:
                return client.post("/account/reset/confirm", data={"token": token, "password": password, "confirmation": password})

        known = request_mail(email)
        missing = request_mail("missing@example.invalid")
        self.assertEqual((known.status_code, known.json), (202, missing.json))
        self.assertEqual(missing.status_code, 202)
        drain()
        first, = inbox_tokens()
        record = db.select_one("password_reset_links", user_id=uid)
        self.assertEqual(record["digest"], digest_token(first))
        remaining = datetime.fromisoformat(record["expires_at"]).timestamp() - datetime.now(timezone.utc).timestamp()
        self.assertTrue(1700 < remaining <= 1801)
        self.assertEqual(http.get("/account/reset").status_code, 200)
        with http.get("/static/password-reset.js") as script:
            self.assertEqual(script.status_code, 200)
        db.update("password_reset_links", {"user_id": uid}, {"expires_at": "2000-01-01T00:00:00Z"})
        self.assertEqual(change(first).status_code, 400)
        self.assertEqual(http.post("/login", json={"email": email, "password": old}).status_code, 200)

        # Advance past the resend throttle without waiting a minute.
        app.extensions["cache"].delete_prefix("password_reset_request:")
        self.assertEqual(request_mail(email).status_code, 202)
        drain()
        token, = set(inbox_tokens()) - {first}
        self.assertEqual(change(token, "short").status_code, 400)
        self.assertEqual(change(first).status_code, 400)
        gate = Barrier(2)

        def compete(_):
            gate.wait(timeout=5)
            return change(token).status_code

        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(sorted(pool.map(compete, range(2))), [200, 400])
        self.assertEqual(change(token).status_code, 400)
        self.assertIsNone(db.select_one("password_reset_links", user_id=uid))
        self.assertEqual(http.get("/me", headers=auth).status_code, 401)
        self.assertEqual(http.post("/login", json={"email": email, "password": old}).status_code, 401)
        login = http.post("/login", json={"email": email, "password": new})
        self.assertEqual(login.status_code, 200)
        self.assertEqual(http.get("/me", headers={"Authorization": "Bearer " + login.json["jwt"]}).status_code, 200)
