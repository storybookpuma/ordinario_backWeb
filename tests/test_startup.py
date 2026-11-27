import unittest
from types import SimpleNamespace

from src.app import create_app
from src.utils.cache import TimedCache


class StartupTests(unittest.TestCase):
    def test_liveness_does_not_require_repository_schema_management(self):
        # Nothing is exposed on the injected repositories: a startup DDL call
        # (or a return to the former repository index hooks) fails this test.
        app = create_app(
            {"TESTING": True, "IS_PRODUCTION": False, "JWT_SECRET_KEY": "synthetic-test-jwt-key"},
            repos=SimpleNamespace(), cache=TimedCache(),
        )
        response = app.test_client().get("/healthz")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json["status"], "ok")
