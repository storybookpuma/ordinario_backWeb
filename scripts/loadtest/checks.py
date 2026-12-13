"""End-to-end checks on throwaway services. Never accept a server address."""

from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread

import requests
from spotipy import SpotifyException

from scripts.loadtest.stack import stack
from src.services.catalog_limits import catalog_client, retry_seconds


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def check_provider_transport():
    """Use the real HTTP adapter against a loopback-only error responder."""
    calls = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            calls.append(1)
            self.send_response(self.server.status)
            self.send_header("Retry-After", "41")
            self.end_headers()
            self.wfile.write(b'{"error":{"message":"local probe"}}')

        def log_message(self, *args):
            pass

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            client = catalog_client("synthetic", timeout=2)
            client._session.trust_env = False
            client.prefix = f"http://127.0.0.1:{server.server_port}/"
            for code in (503, 429):
                server.status = code
                try:
                    client.search("fixture")
                except SpotifyException as exc:
                    require(exc.http_status == code, "Status reclassified by transport")
                    require(retry_seconds(exc) == 41, "Lost Retry-After")
                else:
                    raise AssertionError("Expected provider failure")
            require(len(calls) == 2, "Transport retried an unsuccessful response")
        finally:
            server.shutdown()
            thread.join(timeout=3)
    print("HTTP transport preserved provider status, delay and request count.")


def main():
    check_provider_transport()
    with stack(1, 4, large_profiles=True) as local, requests.Session() as client:
        client.trust_env = False
        first, second = local.db.query(
            "select id from public.app_users where username in ('large_a','large_b') order by username"
        ).splitlines()

        def request(path, actor=0, status=200, body=None, market="MX", method=None):
            response = client.request(
                method or ("POST" if body else "GET"),
                local.base + path,
                headers={
                    "Authorization": "Bearer " + local.tokens[actor],
                    "X-Catalog-Market": market,
                },
                json=body,
                allow_redirects=False,
                timeout=12,
            )
            require(
                response.status_code == status,
                f"{path.split('?')[0]}: expected {status}, got {response.status_code}",
            )
            return response

        local.db.query("""
            insert into public.songbox_editorial_tags(catalog_item_id,genre,release_year)
            select distinct catalog_item_id,'Indie',1998 from public.ratings
            where entity_type='song' and entity_id='song-582';
        """)
        chart = "/charts/top_rated?entityType=song&limit=50&days=7&sort=weighted"
        page = request(chart).json()
        require(len(page["items"]) == 50, "Missing chart winners")
        require(page["ranking"]["genres"] == ["Indie"], "Missing SongBox editorial choice")
        require(page["ranking"]["decades"] == [1990], "Missing editorial year")
        for market in ("MX", "ES"):
            hits = request(chart + "&genre=Indie&decade=1990&minVotes=10", market=market).json()["items"]
            require(len(hits) == 1 and hits[0]["entityId"] == "song-582", "Filtered after limiting")
            require(hits[0]["ratingCount"] == 20 and hits[0]["image"], "Lost vote total or display data")
        require(request(chart + "&minVotes=25").json()["items"] == [], "Minimum ignored")
        request(chart + "&decade=1993", status=400)
        print("Community rankings filtered the full vote set with SongBox editorial tags.")

        def overlap(target, actor=0, status=200):
            return request("/profile_compatibility?profile_id=" + target, actor, status).json()

        def badges(actor):
            return {b["id"] for b in request("/badges", actor).json()["badges"]}

        expected = {
            "score",
            "tasteLabel",
            "sharedCount",
            "totalCompared",
            "sharedItems",
            "topSharedArtists",
            "sharedRatingsCount",
            "closestRatings",
        }
        data = overlap(second)
        require(set(data) == expected, "Compatibility contract changed")
        require((data["score"], data["tasteLabel"]) == (37, "Different lanes"), "Weighting mismatch")
        require(
            (data["sharedCount"], data["totalCompared"], len(data["sharedItems"])) == (10, 2010, 8),
            "Favorites truncated",
        )
        require(
            data["sharedRatingsCount"] == 6
            and [r["diff"] for r in data["closestRatings"]] == [0, 1, 2, 3, 4],
            "Missing late votes",
        )
        require(overlap(first)["score"] == 100, "Self comparison")
        require(overlap(first, 1)["score"] == data["score"], "Asymmetric score")
        preview = request("/public_profile/large_b").json()
        require(
            len(preview["favorites"]) == 24 and preview["counts"]["favorites"] == 1010,
            "Preview must not truncate the total",
        )
        require(all(card["name"] and card["image"] for card in preview["favorites"]), "Lost cover or title")
        require(
            request("/public_profile/large_b").json()["favorites"] == preview["favorites"], "Unstable ties"
        )
        unlocked = badges(0)
        require(
            {
                "seasoned_listener",
                "taste_nomad",
                "midnight_curator",
                "taste_oracle",
                "founding_listener",
                "deep_diver",
            }
            <= unlocked,
            "Missing late awards",
        )
        require(
            not {"generous_rater", "golden_ear", "archive_keeper"} & unlocked,
            "Early average or private award",
        )
        require("golden_ear" in badges(1), "Second account has different results")
        require("night_owl" not in badges(1), "Unexpected before writing")
        local.db.query("""
            insert into public.ratings(user_id,entity_type,entity_id,rating,created_at)
            select md5('large-b')::uuid, 'album', 'night-' || i, 9, '2025-01-01 04:00Z'
            from generate_series(1,5) i;
        """)
        request(
            "/rate_entity",
            actor=1,
            status=201,
            body={"entityType": "song", "entityId": "song-1", "rating": 9},
        )
        require("night_owl" in badges(1), "Warm badges survived a vote")
        request("/block_user", body={"profile_id": second})
        overlap(second, 0, 404)
        overlap(first, 1, 404)
        request("/unblock_user", body={"profile_id": second})
        require(overlap(second) == data, "Unblock did not restore compatibility")
        vote = {"entityType": "album", "entityId": "late-1", "rating": 10}
        request("/rate_entity", actor=1, method="PUT", body=vote)
        edited = overlap(second)
        require(
            edited["score"] < data["score"] and edited["closestRatings"][0]["diff"] == 1,
            "Edited vote was not reflected",
        )
        request("/rate_entity", actor=1, method="DELETE", body=vote)
        require(overlap(second)["sharedRatingsCount"] == 5, "Removed vote still counted")
        print("Large profiles, award invalidation and two-way blocking passed.")

        path = "/search?type=song&q="
        failed = request(path + "fixture-timeout", status=503)
        require(failed.json()["code"] == "catalog_unavailable", "Timeout reported as empty results")
        denied = request(path + "fixture-denied", status=503)
        require(denied.json()["code"] == "catalog_unavailable", "Lost permission misreported")
        require(request(path + "fixture-empty").json()["results"] == [], "Valid empty page reported as error")
        require(request(path + "demo").json()["results"][0]["id"] == "track-MX", "Failure cached as success")
        limited = request(path + "fixture-throttle", status=503)
        require(limited.headers["X-Provider-Calls"] == "1", "Provider did not receive test request")
        paused = request(path + "different", actor=1, market="ES", status=503)
        require(paused.headers["X-Provider-Calls"] == "0", "Shared cooldown ignored")
        require("Retry-After" in paused.headers, "Missing backoff")
        local_result = request(path + "Prueba").json()
        require(local_result["results"] and local_result["source"] == "read_model", "Local fallback lost")
        require(request(path + "demo").headers["X-Provider-Calls"] == "0", "Warm cache lost")
        print("Provider timeout, shared 429 across countries, cached and local fallback passed.")

        request("/logout", method="POST")
        request("/badges", status=401)
        require("golden_ear" in badges(1), "Logout affected another account")
        print("Session revocation and isolation passed.")

        for process, name in ((local.rest, "database"), (local.redis_process, "redis")):
            process.terminate()
            process.wait(timeout=8)
            dependencies = request("/readyz", status=503).json()["dependencies"]
            require(dependencies[name] == "unavailable", "False readiness for " + name)
            require(request("/healthz").json()["status"] == "ok", "Liveness must be independent")
        print("Local PostgREST and Redis outages correctly detected.")


if __name__ == "__main__":
    main()
