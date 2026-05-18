from src.app import app, users_repository
from src.security import encrypt_token, TOKEN_PREFIX


def main():
    with app.app_context():
        users = users_repository.client.select(users_repository.table, limit=1000)
        updated = 0
        for user in users:
            payload = {}
            access_token = user.get("spotify_access_token")
            refresh_token = user.get("spotify_refresh_token")
            if access_token and not str(access_token).startswith(TOKEN_PREFIX):
                payload["spotify_access_token"] = encrypt_token(app, access_token)
            if refresh_token and not str(refresh_token).startswith(TOKEN_PREFIX):
                payload["spotify_refresh_token"] = encrypt_token(app, refresh_token)
            if payload:
                users_repository.client.update(users_repository.table, {"id": user["id"]}, payload)
                updated += 1
        print({"updatedUsers": updated})


if __name__ == "__main__":
    main()
