"""Expire abandoned imports and private uploads. Dry-run unless --apply is passed."""
import argparse
from datetime import datetime, timedelta, timezone


def stale_objects(client, bucket, before, prefix=""):
    offset = 0
    while True:
        rows = client.list_storage(bucket, prefix=prefix, offset=offset)
        for row in rows:
            path = f"{prefix}/{row['name']}".lstrip("/")
            if row.get("id") is None:
                yield from stale_objects(client, bucket, before, path)
            elif row.get("created_at"):
                created = datetime.fromisoformat(row["created_at"].replace("Z", "+00:00"))
                if created < before:
                    yield path
        if len(rows) < 100:
            return
        offset += len(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--hours", type=int, default=48)
    args = parser.parse_args()
    if args.hours < 24:
        parser.error("Retention must be at least 24 hours (jobs expire in one hour).")
    from src.app import app
    before = datetime.now(timezone.utc) - timedelta(hours=args.hours)
    with app.app_context():
        client = app.extensions["supabase"]
        bucket = app.config["SPOTIFY_IMPORT_BUCKET"]
        files = list(stale_objects(client, bucket, before))
        print({"apply": args.apply, "stale_files": len(files), "cutoff": before.isoformat()})
        if args.apply:
            # Expiry affects only incomplete batches; completed history stays intact.
            removed = client.rpc("expire_spotify_imports", {"p_before": before.isoformat()})
            for path in files:
                client.delete_storage(bucket, path)
            print({"staged_signals_removed": removed, "files_removed": len(files)})


if __name__ == "__main__":
    main()
