"""WSGI entry point used only inside the disposable benchmark."""

import os
import time
from pathlib import Path
from unittest.mock import patch

from flask import g
from requests import Timeout
from spotipy import SpotifyException

from src.app import create_app, create_session_token


def search(self, q, type, market, **kwargs):
    g.provider_calls = g.get("provider_calls", 0) + 1
    time.sleep(0.025)
    if q == "fixture-timeout":
        raise Timeout("Simulated provider timeout")
    if q == "fixture-denied":
        raise SpotifyException(403, -1, "Simulated permission loss")
    if q == "fixture-empty":
        return {"tracks": {"items": []}}
    if q == "fixture-throttle":
        raise SpotifyException(429, -1, "Simulated throttle", headers={"Retry-After": "45"})
    if type != "track":
        raise ValueError("Unexpected provider request")
    return {
        "tracks": {
            "items": [
                {
                    "id": f"track-{market}",
                    "name": f"Demo {market}",
                    "artists": [{"name": "Fixture"}],
                    "album": {"images": [{"url": "https://example.invalid/song"}]},
                }
            ]
        }
    }


def application():
    root = Path(os.environ["SONGBOX_LOAD_ROOT"])
    if not (root / "destination/data/PG_VERSION").is_file() or not os.environ["SUPABASE_URL"].startswith(
        "http://127.0.0.1:"
    ):
        raise RuntimeError("Use python -m scripts.loadtest")
    patch("spotipy.oauth2.SpotifyClientCredentials.get_access_token", return_value="fixture").start()
    patch("spotipy.Spotify.search", search).start()
    patch("spotipy.Spotify._internal_call", side_effect=AssertionError("Unexpected catalog call")).start()
    app = create_app()
    # The fixture talks to PostgREST directly, without a Supabase gateway.
    app.extensions["supabase"].base_url = os.environ["SUPABASE_URL"]
    with app.app_context():
        users = app.extensions["supabase"].select("app_users", columns="id,username", order="username.asc")
        tokens = [
            create_session_token(u["id"])
            for u in users
            if u["username"].startswith(os.environ["SONGBOX_TEST_SUBJECTS"])
        ]
        # Keep each worker's connection pool private. The parent never forks
        # a process that already has a live PostgREST connection.
        sessions = root / f"{os.getpid()}.tmp"
        sessions.write_text("\n".join(tokens), encoding="utf-8")
        sessions.replace(root / f"{os.getpid()}.sessions")

    @app.after_request
    def measurements(response):
        response.headers["X-DB-Calls"] = str(g.supabase_calls)
        response.headers["X-Provider-Calls"] = str(g.get("provider_calls", 0))
        return response

    return app
