import os
import re
import unittest
from unittest.mock import MagicMock

from src.utils.cache import TimedCache


def form_token(response):
    return re.search(r'name="csrf" value="([^"]+)"', response.get_data(as_text=True))[1]


class PublicPageTests(unittest.TestCase):
    def setUp(self):
        from src.app import create_app
        self.app = create_app({"TESTING": True, "IS_PRODUCTION": False, "SPOTIFY_PERSONAL_FEATURES": False,
                               "SUPPORT_EMAIL": "help@example.invalid", "SONGBOX_OPERATOR": "Equipo de prueba"},
                              repos=MagicMock(), cache=TimedCache())
        self.client = self.app.test_client()

    def test_anonymous_navigation(self):
        from src.blueprints.community_rules import RULES
        for path in ("/privacy", "/terms", "/support", "/community-guidelines"):
            result = self.client.get(path)
            self.assertEqual(result.status_code, 200)
            html = result.get_data(as_text=True)
            self.assertIn('lang="es-MX"', html)
            self.assertIn('aria-current="page"', html)
            for target in re.findall(r'href="(/[^"#]+)', html):
                with self.client.get(target) as linked:
                    self.assertEqual(linked.status_code, 200, target)
        self.assertIn(b"help@example.invalid", self.client.get("/support").data)
        self.assertIn(b"Equipo de prueba", self.client.get("/privacy").data)
        for rule in RULES:
            self.assertIn(rule["body"], self.client.get("/community-guidelines").get_data(as_text=True))
        self.assertEqual(self.client.get("/community-rules").status_code, 401)

    def test_invalid_requests_are_not_stored(self):
        db = self.app.extensions["supabase"] = MagicMock()
        token = form_token(self.client.get("/support"))
        data = dict(email="guest@example.invalid", topic="privacy", message="Datos", csrf=token)
        self.assertEqual(self.app.test_client().post("/support", data=data).status_code, 400)
        for change in ({"email": "bad"}, {"message": "   "}, {"topic": "bad"}, {"csrf": "invalid"}):
            self.assertEqual(self.client.post("/support", data={**data, **change}).status_code, 400)
        db.upsert_many.assert_not_called()


@unittest.skipUnless(os.getenv("SONGBOX_SUPPORT_QA") == "isolated", "requires disposable database")
class SupportIntegration(unittest.TestCase):
    def test_anonymous_ticket_and_retry(self):
        from src.app import app
        client = app.test_client()
        token = form_token(client.get("/support"))
        other = form_token(client.get("/support"))
        data = dict(email="guest@example.invalid", topic="privacy", message="Solicitud de acceso", csrf=token)
        for csrf in (token, token, other):
            result = client.post("/support", data={**data, "csrf": csrf}, follow_redirects=True)
            self.assertEqual(result.status_code, 200)
            self.assertIn(b"Solicitud registrada", result.data)
            self.assertNotIn(b"guest@example.invalid", result.data)
        rows = app.extensions["supabase"].select("support_requests", email=data["email"])
        self.assertEqual(len(rows), 2)
        self.assertTrue(all(row["message"] == data["message"] for row in rows))
        self.assertNotIn(b"Solicitud registrada", client.get("/support").data)
