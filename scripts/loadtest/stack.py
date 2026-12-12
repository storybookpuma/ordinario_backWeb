"""No targets are configurable. All services run in a temporary directory on loopback."""

import logging
import os
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path

import jwt
import requests
from redis import Redis, RedisError

from scripts.rehearse_restore import DATABASE, FIXTURES, ROOT, verified_restore
from src.blueprints.community_rules import RULES_VERSION


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextmanager
def service(command, env, log):
    with log.open("wb") as out:
        process = subprocess.Popen(command, cwd=ROOT, env=env, stdout=out, stderr=subprocess.STDOUT)
        try:
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=35)


def wait_for(processes, check):
    for _ in range(200):
        if any(p.poll() is not None for p in processes):
            raise RuntimeError("An isolated service exited during startup")
        try:
            if check():
                return
        except (RedisError, requests.ConnectionError, requests.Timeout):
            pass
        time.sleep(0.05)
    raise TimeoutError("The local service did not become ready")


@dataclass
class LocalServices:
    base: str
    tokens: list[str]
    redis: Redis
    db: object
    server: subprocess.Popen
    rest: subprocess.Popen
    redis_process: subprocess.Popen

    def reset_fixture(self):
        if (
            self.redis_process.poll() is not None
            or self.redis.info("server")["process_id"] != self.redis_process.pid
        ):
            raise RuntimeError("Only the private Redis subprocess may be reset")
        self.redis.flushdb()

    def rss_kib(self):
        """Sample summed Linux RSS, including shared pages once per process."""
        parent = self.server.pid
        children = Path(f"/proc/{parent}/task/{parent}/children")
        if not children.exists():
            return None
        pids = [str(parent), *children.read_text().split()]
        return sum(
            int(line.split()[1])
            for pid in pids
            for line in Path(f"/proc/{pid}/status").read_text().splitlines()
            if line.startswith("VmRSS:")
        )


@contextmanager
def stack(workers, threads, *, large_profiles=False):
    pg = Path(subprocess.check_output(["pg_config", "--bindir"], text=True).strip())
    if not shutil.which("postgrest"):
        raise SystemExit("Add the PostgREST executable to PATH")
    with (
        tempfile.TemporaryDirectory(prefix="songbox-load-", dir="/tmp") as tmp,
        ExitStack() as pool,
    ):
        root = Path(tmp)
        db = pool.enter_context(verified_restore(pg, root))
        db.env["PGOPTIONS"] += f" -c songbox.rules_version={RULES_VERSION}"
        db.query(files=[Path(__file__).with_name("seed.sql")])
        if large_profiles:
            db.query(files=[FIXTURES / "large_profiles.sql"])
        plan = db.query("explain (analyze, buffers) select * from public.top_rated_entities('song', 20);")
        logging.info("Ranking plan\n%s", plan)
        common = {
            "HOME": tmp,
            "PATH": os.environ["PATH"],
            "LC_ALL": "C.UTF-8",
            "PYTHONDONTWRITEBYTECODE": "1",
        }
        sock = root / "redis.sock"
        redis_proc = pool.enter_context(
            service(
                [
                    "redis-server",
                    "--port",
                    "0",
                    "--unixsocket",
                    str(sock),
                    "--unixsocketperm",
                    "700",
                    "--dir",
                    tmp,
                    "--save",
                    "",
                    "--appendonly",
                    "no",
                ],
                common,
                root / "redis.log",
            )
        )
        redis = Redis(unix_socket_path=str(sock), socket_timeout=3)
        pool.callback(redis.close)
        wait_for([redis_proc], lambda: redis.info("server")["process_id"] == redis_proc.pid)
        secret = secrets.token_hex(32)
        rest_port = port()
        rest = pool.enter_context(
            service(
                ["postgrest"],
                dict(
                    common,
                    PGRST_DB_URI=f"postgresql://authenticator@/{DATABASE}?host={db.folder}",
                    PGRST_DB_SCHEMAS="public",
                    PGRST_DB_ANON_ROLE="anon",
                    PGRST_DB_MAX_ROWS="1000",
                    PGRST_SERVER_HOST="127.0.0.1",
                    PGRST_SERVER_PORT=str(rest_port),
                    PGRST_JWT_SECRET=secret,
                ),
                root / "rest.log",
            )
        )
        url = f"http://127.0.0.1:{rest_port}"
        probe = pool.enter_context(requests.Session())
        probe.trust_env = False
        key = jwt.encode({"role": "service_role"}, secret, algorithm="HS256")
        wait_for(
            [rest],
            lambda: (
                probe.get(
                    url + "/app_users?select=id&limit=1",
                    headers={"Authorization": "Bearer " + key},
                    timeout=1,
                    allow_redirects=False,
                ).status_code
                == 200
            ),
        )
        bind = f"127.0.0.1:{port()}"
        env = dict(
            common,
            SONGBOX_LOAD_ROOT=tmp,
            SONGBOX_TEST_SUBJECTS="large_" if large_profiles else "bench_",
            APP_ENV="production",
            CORS_ORIGINS="https://example.invalid",
            SECRET_KEY=secrets.token_hex(32),
            JWT_SECRET_KEY=secrets.token_hex(32),
            SUPABASE_URL=url,
            SUPABASE_SERVICE_ROLE_KEY=key,
            REDIS_URL=f"unix://{sock}",
            PYTHON_DOTENV_DISABLED="1",
            SPOTIFY_CLIENT_ID="fixture",
            SPOTIFY_CLIENT_SECRET="fixture",
            NO_PROXY="127.0.0.1",
            HTTP_PROXY="http://127.0.0.1:1",
            HTTPS_PROXY="http://127.0.0.1:1",
        )
        server = pool.enter_context(
            service(
                [
                    sys.executable,
                    "-m",
                    "gunicorn",
                    "scripts.loadtest.fixture:application()",
                    "--graceful-timeout",
                    "3",
                    "-b",
                    bind,
                    "-w",
                    str(workers),
                    "--threads",
                    str(threads),
                ],
                env,
                root / "api.log",
            )
        )
        base = "http://" + bind
        try:
            wait_for(
                [server, rest, redis_proc],
                lambda: (
                    len(list(root.glob("*.sessions"))) >= workers
                    and probe.get(base + "/readyz", timeout=2, allow_redirects=False).status_code == 200
                ),
            )
            tokens = next(root.glob("*.sessions")).read_text().splitlines()
            if len(tokens) != (2 if large_profiles else 100):
                raise RuntimeError("Unexpected set of test users")
            yield LocalServices(base, tokens, redis, db, server, rest, redis_proc)
        except Exception:
            for file in ("rest.log", "api.log"):
                lines = (root / file).read_text(errors="replace").splitlines()
                logging.error("%s: %s", file, [line[:160] for line in lines if "Error:" in line][-4:])
            raise
