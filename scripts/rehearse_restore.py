"""Rehearse a migration and a logical restore on two disposable PostgreSQL clusters."""

import argparse
import hashlib
import subprocess
import tempfile
from contextlib import contextmanager
from pathlib import Path
from time import monotonic

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "restore"
MIGRATIONS = ROOT / "supabase" / "migrations"
CATALOG_MIGRATION = "202612090001_catalog_item_identity.sql"
DATABASE = "songbox_rehearsal"


class LocalPostgres:
    """Only a private Unix socket. Never inherit libpq settings or the app environment."""

    def __init__(self, binaries, folder):
        self.bin = binaries
        self.folder = folder
        self.data = folder / "data"
        self.env = {
            "HOME": str(folder),
            "PATH": f"{binaries}:/usr/bin:/bin",
            "LC_ALL": "C",
            "PGHOST": str(folder),
            "PGUSER": "postgres",
            "PGOPTIONS": (
                "-c client_min_messages=warning -c plpgsql.check_asserts=on "
                "-c songbox.restore_drill=on"
            ),
        }

    def run(self, name, *args, sql=""):
        result = subprocess.run(
            [self.bin / name, *args],
            cwd=self.folder,
            env=self.env,
            input=sql,
            encoding="utf-8",
            capture_output=True,
            check=False,
        )
        if result.returncode:
            raise RuntimeError(f"{name} failed: {result.stderr or result.stdout}")
        return result.stdout

    @contextmanager
    def running(self):
        self.folder.mkdir(mode=0o700)
        self.run(
            "initdb",
            "-D",
            self.data,
            "-U",
            "postgres",
            "-E",
            "UTF8",
            "--no-locale",
            "--auth-local=trust",
            "--auth-host=reject",
        )
        log = self.folder / "postgres.log"
        try:
            self.run(
                "pg_ctl",
                "-D",
                self.data,
                "-l",
                log,
                "-o",
                # Synthetic credits acquire over 10,000 distinct transaction locks in one rollback.
                f"-c listen_addresses='' -k {self.folder} -c unix_socket_permissions=0700 -c max_locks_per_transaction=256",
                "-w",
                "start",
            )
            self.run("createdb", DATABASE)
            self.query(
                "create role anon; create role authenticated; create role service_role bypassrls;"
            )
            yield self
        except RuntimeError:
            if log.exists():
                print(log.read_text(encoding="utf-8")[-1500:])
            raise
        finally:
            if (self.data / "postmaster.pid").exists():
                self.run("pg_ctl", "-D", self.data, "-m", "fast", "-w", "stop")

    def query(self, sql="", *, files=(), transactional=False):
        args = [arg for file in files for arg in ("-f", file)]
        if transactional:
            args.insert(0, "--single-transaction")
        return self.run("psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-d", DATABASE, *args, sql=sql)

    def snapshot(self):
        # The fixture is small. Include empty tables and all columns, independent of heap order.
        fingerprints = self.query(r"""
            select format(
              'select %L, count(*), encode(sha256(convert_to(coalesce(
                 jsonb_agg(to_jsonb(t) order by to_jsonb(t))::text, ''[]''), ''UTF8'')), ''hex'')
               from %I.%I t', schemaname || '.' || tablename, schemaname, tablename)
            from pg_tables where schemaname in ('public', 'storage')
            order by schemaname, tablename
            \gexec
        """)
        schema = self.run("pg_dump", "--schema-only", "-d", DATABASE)
        # Recent pg_dump versions randomize these two psql guard lines on every invocation.
        ddl = "\n".join(
            line
            for line in schema.splitlines()
            if not line.startswith(("\\restrict ", "\\unrestrict "))
        )
        return fingerprints.splitlines(), hashlib.sha256(ddl.encode()).hexdigest()


@contextmanager
def verified_restore(binaries, workspace):
    """Yield the isolated, verified destination for optional API smoke tests."""
    migrations = sorted(MIGRATIONS.glob("*.sql"))
    split = migrations.index(MIGRATIONS / CATALOG_MIGRATION)
    contracts = [
        ROOT / "tests" / "operational_contract.sql",
        ROOT / "tests" / "spotify_privacy.sql",
        ROOT / "tests" / "catalog_activity_links.sql",
        FIXTURES / "verify.sql",
        FIXTURES / "phase3.sql",
        FIXTURES / "community_charts.sql",
        FIXTURES / "artist_highlights.sql",
    ]
    backup = workspace / "fixture.dump"
    with LocalPostgres(binaries, workspace / "source").running() as source:
        source.query(files=[FIXTURES / "bootstrap.sql"])
        for migration in migrations:
            if migration.name == CATALOG_MIGRATION:
                source.query(files=[FIXTURES / "seed.sql"])
            source.query(files=[migration], transactional=True)
        print(f"{len(migrations)} migrations applied, historical fixture after migration {split}.")
        source.query(files=contracts)
        before = source.snapshot()
        source.run("pg_dump", "-Fc", "-d", DATABASE, "-f", backup)
        checksum = hashlib.sha256(backup.read_bytes()).digest()

    # A fresh cluster also catches missing dependencies accidentally left in the source.
    with LocalPostgres(binaries, workspace / "destination").running() as destination:
        if hashlib.sha256(backup.read_bytes()).digest() != checksum:
            raise RuntimeError("Backup changed before restore")
        start = monotonic()
        destination.run(
            "pg_restore", "--exit-on-error", "--single-transaction", "-d", DATABASE, backup
        )
        elapsed = monotonic() - start
        rows, schema = destination.snapshot()
        if schema != before[1]:
            raise RuntimeError("Schema or grants changed after restore")
        if rows != before[0] or not rows:
            changed = sorted({row.split("|")[0] for row in set(rows) ^ set(before[0])})
            raise RuntimeError(f"Restored table fingerprints differ: {changed}")
        destination.query(files=contracts)
        print(
            f"Restored {backup.stat().st_size} bytes in {elapsed:.3f}s. "
            f"Schema, grants and {len(rows)} table fingerprints match."
        )
        print(f"{len(contracts)} SQL checks passed on each cluster. Synthetic data only.")
        yield destination


def main():
    argparse.ArgumentParser(description=__doc__).parse_args()
    try:
        binaries = Path(subprocess.check_output(["pg_config", "--bindir"], text=True).strip())
    except FileNotFoundError:
        raise SystemExit("Install PostgreSQL 15+ with pg_config and pgcrypto.") from None
    if not (binaries / "initdb").is_file():
        raise SystemExit("Install a PostgreSQL 15+ server and pgcrypto matching pg_config.")
    with tempfile.TemporaryDirectory(prefix="songbox-drill-", dir="/tmp") as folder:
        with verified_restore(binaries, Path(folder)) as db:
            print(
                db.query("""
                select count(*) || ' accounts and ' ||
                    (select count(*) from public.catalog_items) || ' catalog items recovered.'
                from public.app_users;
            """).strip()
            )


if __name__ == "__main__":
    main()
