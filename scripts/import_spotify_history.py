import argparse
from pathlib import Path

from src.app import app, repositories, users_repository
from src.services.spotify_import import import_spotify_history


def main():
    parser = argparse.ArgumentParser(description="Import Spotify Extended Streaming History for a SongBox user.")
    parser.add_argument("--email", required=True)
    parser.add_argument("--file", required=True)
    parser.add_argument("--mark-plus", action="store_true")
    parser.add_argument("--mode", choices=["replace", "merge"], default="replace")
    args = parser.parse_args()

    path = Path(args.file)
    if not path.exists():
        raise SystemExit(f"File not found: {path}")

    with app.app_context():
        user = users_repository.find_by_email(args.email.lower())
        if not user:
            raise SystemExit(f"User not found: {args.email}")
        if args.mark_plus:
            users_repository.update_by_email(args.email.lower(), {"$set": {"plan": "plus"}})
            user = users_repository.find_by_email(args.email.lower())

        with path.open("rb") as stream:
            result = import_spotify_history(
                repositories,
                user["_id"],
                filename=path.name,
                file_bytes=stream,
                mode=args.mode,
            )
        print(result)


if __name__ == "__main__":
    main()
