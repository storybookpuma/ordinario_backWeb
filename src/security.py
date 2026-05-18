from cryptography.fernet import Fernet, InvalidToken


TOKEN_PREFIX = "enc:"


def _get_fernet(app):
    key = app.config.get("TOKEN_ENCRYPTION_KEY")
    if not key:
        if app.config.get("IS_PRODUCTION"):
            raise RuntimeError("TOKEN_ENCRYPTION_KEY is required in production.")
        key = Fernet.generate_key().decode("utf-8")
        app.config["TOKEN_ENCRYPTION_KEY"] = key
    return Fernet(key.encode("utf-8") if isinstance(key, str) else key)


def encrypt_token(app, token):
    if not token or str(token).startswith(TOKEN_PREFIX):
        return token
    encrypted = _get_fernet(app).encrypt(str(token).encode("utf-8")).decode("utf-8")
    return f"{TOKEN_PREFIX}{encrypted}"


def decrypt_token(app, token):
    if not token or not str(token).startswith(TOKEN_PREFIX):
        return token
    encrypted = str(token)[len(TOKEN_PREFIX):]
    try:
        return _get_fernet(app).decrypt(encrypted.encode("utf-8")).decode("utf-8")
    except InvalidToken as exc:
        raise RuntimeError("Invalid encrypted token.") from exc
