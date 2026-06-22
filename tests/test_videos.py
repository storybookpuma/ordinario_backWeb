import importlib
import os
import unittest


os.environ.setdefault("JWT_SECRET_KEY", "test-jwt-secret")
os.environ.setdefault("SECRET_KEY", "test-secret")
os.environ.setdefault("SUPABASE_URL", "https://example.supabase.co")
os.environ.setdefault("SUPABASE_SERVICE_ROLE_KEY", "test-service-role-key")
os.environ.setdefault("CREATE_DB_INDEXES", "false")


class FakeResponse:
    status_code = 200
    text = "{}"

    def raise_for_status(self):
        return None

    def json(self):
        return {
            "items": [
                {
                    "id": {"videoId": "video-1"},
                    "snippet": {
                        "title": "SongBox Session",
                        "channelTitle": "SongBox",
                        "thumbnails": {"high": {"url": "https://example.com/thumb.jpg"}},
                    },
                }
            ]
        }


class VideosTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app_module = importlib.import_module("src.app")
        cls.app_module.app.config["TESTING"] = True

    def setUp(self):
        self.client = self.app_module.app.test_client()
        self.app_module.app.extensions["cache"].clear()

    def test_videos_returns_empty_without_youtube_key(self):
        original_key = self.app_module.YOUTUBE_API_KEY
        self.app_module.YOUTUBE_API_KEY = None
        try:
            response = self.client.get("/videos")
        finally:
            self.app_module.YOUTUBE_API_KEY = original_key

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_json(), {"videos": []})

    def test_videos_formats_youtube_response(self):
        original_key = self.app_module.YOUTUBE_API_KEY
        original_get = self.app_module.requests.get
        self.app_module.YOUTUBE_API_KEY = "youtube-key"
        self.app_module.requests.get = lambda *_args, **_kwargs: FakeResponse()
        try:
            response = self.client.get("/videos")
        finally:
            self.app_module.YOUTUBE_API_KEY = original_key
            self.app_module.requests.get = original_get

        self.assertEqual(response.status_code, 200)
        payload = response.get_json()
        self.assertEqual(payload["videos"][0]["title"], "SongBox Session")
        self.assertEqual(payload["videos"][0]["artist"], "SongBox")
        self.assertEqual(payload["videos"][0]["url"], "https://www.youtube.com/watch?v=video-1")


if __name__ == "__main__":
    unittest.main()
