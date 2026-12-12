"""Start the SongBox development services with local-only infrastructure."""
import argparse
import json
import os
import secrets
import socket
import subprocess
import sys
import time
from contextlib import ExitStack
from io import StringIO
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

from cryptography.fernet import Fernet
from dotenv import dotenv_values, set_key
from redis import Redis
from redis.exceptions import RedisError
from rq import Worker

from src.utils.jobs import SPOTIFY_IMPORT_QUEUE, SPOTIFY_SHORT_QUEUE

BACKEND = Path(__file__).resolve().parents[1]
ENV_FILE = BACKEND / ".env.local"
FRONTEND = BACKEND.parent / "frontend"
API_PORT = 5000
EXPO_PORT = 8082
REDIS_URL = "redis://127.0.0.1:56379/0"
OPTIONAL_ENV = (
    "SPOTIFY_CLIENT_ID", "SPOTIFY_CLIENT_SECRET", "YOUTUBE_API_KEY",
    "REVENUECAT_WEBHOOK_AUTH_KEY", "REVENUECAT_API_KEY", "REVENUECAT_PROJECT_ID",
    "SUPABASE_PUBLIC_URL",
)


def local_url(config, key, schemes):
    value = config.get(key) or ""
    url = urlsplit(value)
    if url.scheme not in schemes or url.hostname not in {"127.0.0.1", "::1", "localhost"}:
        raise SystemExit(f"{key} debe apuntar a un servicio en loopback.")
    return value


def prepare():
    try:
        subprocess.run(["supabase", "start"], check=True)
        status = subprocess.check_output(["supabase", "status", "-o", "env"], text=True)
    except FileNotFoundError as error:
        raise SystemExit("Instala Supabase CLI y agrégala a PATH.") from error
    except subprocess.CalledProcessError as error:
        raise SystemExit(error.returncode) from error
    config = dotenv_values(stream=StringIO(status), interpolate=False)
    api_url = local_url(config, "API_URL", {"http", "https"})
    service_key = config.get("SERVICE_ROLE_KEY")
    if not service_key:
        raise SystemExit("Supabase no devolvió SERVICE_ROLE_KEY.")

    write_local_environment(api_url, service_key)


def write_local_environment(api_url, service_key):
    try:
        with open(ENV_FILE, "x", opener=_private_open) as env:
            env.write(
                f"REDIS_URL={REDIS_URL}\n"
                f"SUPABASE_URL={api_url}\n"
                f"SUPABASE_SERVICE_ROLE_KEY={service_key}\n"
                f"JWT_SECRET_KEY={secrets.token_urlsafe(48)}\n"
                f"SECRET_KEY={secrets.token_urlsafe(48)}\n"
                f"TOKEN_ENCRYPTION_KEY={Fernet.generate_key().decode()}\n"
                f"ADMIN_API_KEY={secrets.token_urlsafe(48)}\n"
            )
    except FileExistsError:
        config = dotenv_values(ENV_FILE, interpolate=False)
        for name, value in (("SUPABASE_URL", api_url), ("SUPABASE_SERVICE_ROLE_KEY", service_key)):
            if config.get(name) != value:
                set_key(ENV_FILE, name, value)
        print(f"Se conservó la configuración local en {ENV_FILE}.")
    else:
        print(f"Se creó {ENV_FILE}.")


def _private_open(path, flags):
    return os.open(path, flags, 0o600)


def app_environment():
    if not ENV_FILE.is_file():
        raise SystemExit("Ejecuta primero python -m scripts.local_dev prepare.")
    config = dotenv_values(ENV_FILE, interpolate=False)
    supabase_url = local_url(config, "SUPABASE_URL", {"http", "https"})
    redis_url = local_url({"REDIS_URL": config.get("REDIS_URL", REDIS_URL)}, "REDIS_URL", {"redis", "rediss"})
    required = ("SUPABASE_SERVICE_ROLE_KEY", "JWT_SECRET_KEY", "SECRET_KEY", "TOKEN_ENCRYPTION_KEY")
    if any(not config.get(key) for key in required):
        raise SystemExit("Faltan las claves locales de Supabase, JWT, Flask o Fernet.")
    return {
        **os.environ,
        **{key: config[key] for key in required},
        **{key: config.get(key) or "" for key in OPTIONAL_ENV},
        "APP_ENV": "development",
        "PYTHON_DOTENV_DISABLED": "1",
        "SUPABASE_URL": supabase_url,
        "REDIS_URL": redis_url,
        "SPOTIFY_REDIRECT_URI": config.get("SPOTIFY_REDIRECT_URI") or "http://127.0.0.1:5000/callback",
        "FRONTEND_DEEP_LINK": config.get("FRONTEND_DEEP_LINK") or "frontsb://login",
        "CORS_ORIGINS": config.get("CORS_ORIGINS") or ",".join(
            f"http://{host}:{port}" for host in ("localhost", "127.0.0.1") for port in (8081, 8082)
        ),
        "SPOTIFY_IMPORT_BUCKET": "spotify-imports",
        "SUPABASE_BUCKET_PROFILE_PICTURES": "profile-pictures",
        "SENTRY_DSN": "",
        "TOKEN_ENCRYPTION_KEY_PREVIOUS": "",
        "ADMIN_API_KEY": config.get("ADMIN_API_KEY") or "",
        "BACKFILL_SECRET": config.get("BACKFILL_SECRET") or "",
    }


def choose_lan_host():
    try:
        # UDP connect selects an interface without sending a packet.
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as client:
            client.connect(("192.0.2.1", 9))
            return client.getsockname()[0]
    except OSError as error:
        raise SystemExit("No se encontró una IP local. Usa --host con la IP de tu computadora.") from error


def check_supabase(env):
    url = f"{env['SUPABASE_URL'].rstrip('/')}/rest/v1/app_users?select=id&limit=1"
    key = env["SUPABASE_SERVICE_ROLE_KEY"]
    request = Request(url, headers={"apikey": key, "Authorization": f"Bearer {key}"})
    try:
        with urlopen(request, timeout=3) as response:
            return isinstance(json.load(response), list)
    except (URLError, OSError, ValueError):
        return False


def check_redis(client):
    try:
        return client.ping()
    except RedisError:
        return False


def check_api(api_url):
    try:
        with urlopen(f"{api_url}/readyz", timeout=3) as response:
            payload = json.load(response)
        return payload.get("status") == "ready" and payload.get("database_provider") == "supabase"
    except (URLError, OSError, ValueError):
        return False


def running_metro(expo_url):
    try:
        with urlopen(f"{expo_url}/status", timeout=2) as response:
            if response.read(128) != b"packager-status:running":
                return False
            root = response.headers.get("X-React-Native-Project-Root")
            if not root or Path(root).resolve() != FRONTEND:
                raise SystemExit(f"El puerto {EXPO_PORT} pertenece a otro proyecto de Expo.")
            return True
    except (URLError, OSError):
        return False


def spotify_callback_address(env):
    uri = urlsplit(env["SPOTIFY_REDIRECT_URI"])
    if uri.scheme == "http" and uri.hostname in {"127.0.0.1", "::1"} and uri.path == "/callback":
        return uri.hostname, uri.port or 80
    return None


def running_spotify_callback(env):
    uri = urlsplit(env["SPOTIFY_REDIRECT_URI"])
    try:
        with urlopen(f"{uri.scheme}://{uri.netloc}/auth/spotify/local", timeout=2) as response:
            return b"C\xc3\xb3digo de SongBox" in response.read(4096)
    except (URLError, OSError):
        return False


def wait_for(check, label, process=None, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process is not None and process.poll() is not None:
            raise SystemExit(f"{label} terminó antes de quedar disponible. Revisa el mensaje anterior.")
        if check():
            return
        time.sleep(0.5)
    raise SystemExit(f"{label} no respondió. Revisa el proceso y el puerto configurado.")


def stop_child(process):
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def start_child(stack, command, *, cwd, env=None):
    process = subprocess.Popen(command, cwd=cwd, env=env)
    stack.callback(stop_child, process)
    return process


def run_dev(host, *, check_only):
    expo_cli = FRONTEND / "node_modules" / "expo" / "bin" / "cli"
    if not expo_cli.is_file():
        raise SystemExit("Instala las dependencias de frontend con npm ci.")
    if not ENV_FILE.is_file() and not check_only:
        prepare()
    env = app_environment()
    api_url = f"http://{host}:{API_PORT}"
    expo_url = f"http://{host}:{EXPO_PORT}"

    if not check_supabase(env):
        if check_only:
            raise SystemExit("Postgres/PostgREST local no responde.")
        prepare()
        env = app_environment()
        wait_for(lambda: check_supabase(env), "Postgres/PostgREST")
    print("Postgres/PostgREST local listo.", flush=True)

    redis = Redis.from_url(env["REDIS_URL"], socket_connect_timeout=1, socket_timeout=1)
    with ExitStack() as stack:
        stack.callback(redis.close)
        if not check_redis(redis):
            if check_only:
                raise SystemExit("Redis local no responde.")
            redis_process = start_child(stack, [sys.executable, "-m", "scripts.local_dev", "redis"], cwd=BACKEND)
            wait_for(lambda: check_redis(redis), "Redis", redis_process)
        print("Redis local listo.", flush=True)

        if not check_api(api_url):
            if check_only:
                raise SystemExit(f"La API no responde en {api_url}/readyz.")
            api_process = start_child(
                stack, [sys.executable, "-m", "scripts.local_dev", "api", "--host", host], cwd=BACKEND,
            )
            wait_for(lambda: check_api(api_url), "API local", api_process)
        print(f"API local lista en {api_url}.", flush=True)

        spotify_callback = None
        if env["SPOTIFY_CLIENT_ID"] and env["SPOTIFY_CLIENT_SECRET"] and spotify_callback_address(env):
            if not running_spotify_callback(env):
                if check_only:
                    raise SystemExit("El retorno local de Spotify no responde.")
                spotify_callback = start_child(
                    stack, [sys.executable, "-m", "scripts.local_dev", "spotify-callback"], cwd=BACKEND,
                )
                wait_for(lambda: running_spotify_callback(env), "El retorno local de Spotify", spotify_callback)
            print("Retorno local de Spotify listo en el navegador de la computadora.", flush=True)

        expo_ready = running_metro(expo_url)
        if check_only:
            if not expo_ready:
                raise SystemExit(f"Metro no responde en {expo_url}/status.")
            print(f"Expo Go: exp://{host}:{EXPO_PORT}", flush=True)
            return

        active_queues = {
            name for worker in Worker.all(connection=redis) for name in worker.queue_names()
        }
        new_workers = [
            start_child(stack, [sys.executable, "-m", "scripts.local_dev", service], cwd=BACKEND)
            for queues, service in (({"account-mail", SPOTIFY_SHORT_QUEUE}, "worker"),
                                    ({SPOTIFY_IMPORT_QUEUE}, "import-worker"))
            if not queues.issubset(active_queues)
        ]

        if expo_ready:
            print(f"Metro ya está activo. Abre exp://{host}:{EXPO_PORT} en Expo Go.", flush=True)
            process = spotify_callback or next(iter(new_workers), None)
            if process is not None:
                sys.exit(process.wait())
            return

        expo_env = {
            **os.environ,
            "EXPO_PUBLIC_LOCAL_MODE": "true",
            "EXPO_PUBLIC_API_URL": api_url,
        }
        process = start_child(
            stack, ["node", str(expo_cli), "start", "--go", "--lan", "--port", str(EXPO_PORT)],
            cwd=FRONTEND, env=expo_env,
        )
        sys.exit(process.wait())



def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("service", choices=("prepare", "redis", "api", "worker", "import-worker", "spotify-callback", "dev"))
    parser.add_argument("--host", help="IP a usar en los modos api y dev.")
    parser.add_argument("--check", action="store_true", help="Verifica el entorno sin iniciar procesos (modo dev).")
    args = parser.parse_args()
    os.chdir(BACKEND)
    if args.service == "dev":
        run_dev(args.host or choose_lan_host(), check_only=args.check)
        return
    if args.service == "prepare":
        prepare()
        return
    if args.service == "redis":
        data = BACKEND / ".local" / "redis"
        data.mkdir(parents=True, exist_ok=True)
        redis_url = app_environment()["REDIS_URL"] if ENV_FILE.is_file() else REDIS_URL
        port = urlsplit(redis_url).port or 6379
        os.execvp("redis-server", [
            "redis-server", "--bind", "127.0.0.1", "--port", str(port),
            "--dir", str(data), "--appendonly", "yes",
        ])

    env = app_environment()
    if args.service in {"api", "spotify-callback"}:
        if args.service == "spotify-callback":
            address = spotify_callback_address(env)
            if address is None:
                raise SystemExit("SPOTIFY_REDIRECT_URI debe apuntar a /callback en 127.0.0.1 o ::1.")
            if not env["SPOTIFY_CLIENT_ID"] or not env["SPOTIFY_CLIENT_SECRET"]:
                raise SystemExit("Configura las credenciales de Spotify en backend/.env.local.")
            host, port = address
        else:
            host, port = args.host or "127.0.0.1", API_PORT
        command = [sys.executable, "-m", "flask", "--app", "src.app:create_app", "run", "--host", host, "--port", str(port)]
    else:
        rq_cli = Path(sys.executable).with_name("rq")
        queues = [SPOTIFY_IMPORT_QUEUE] if args.service == "import-worker" else ["account-mail", SPOTIFY_SHORT_QUEUE]
        command = [sys.executable, str(rq_cli), "worker", "--with-scheduler", "--url", env["REDIS_URL"], *queues]
    os.execve(sys.executable, command, env)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(130)
