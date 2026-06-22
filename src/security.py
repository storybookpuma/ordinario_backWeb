from cryptography.fernet import Fernet, InvalidToken


TOKEN_PREFIX = "enc:"


def _get_fernet_keys(app):
    primary = app.config.get("TOKEN_ENCRYPTION_KEY")
    if not primary:
        if app.config.get("IS_PRODUCTION"):
            raise RuntimeError("TOKEN_ENCRYPTION_KEY is required in production.")
        primary = Fernet.generate_key().decode("utf-8")
        app.config["TOKEN_ENCRYPTION_KEY"] = primary
    keys = [primary]
    previous = app.config.get("TOKEN_ENCRYPTION_KEY_PREVIOUS")
    if previous:
        keys.append(previous)
    return keys


def _get_fernet(app):
    return Fernet(_get_fernet_keys(app)[0].encode("utf-8"))


def encrypt_token(app, token):
    if not token or str(token).startswith(TOKEN_PREFIX):
        return token
    encrypted = _get_fernet(app).encrypt(str(token).encode("utf-8")).decode("utf-8")
    return f"{TOKEN_PREFIX}{encrypted}"


def decrypt_token(app, token):
    if not token or not str(token).startswith(TOKEN_PREFIX):
        return token
    encrypted = str(token)[len(TOKEN_PREFIX):]
    for key in _get_fernet_keys(app):
        try:
            return Fernet(key.encode("utf-8") if isinstance(key, str) else key).decrypt(encrypted.encode("utf-8")).decode("utf-8")
        except InvalidToken:
            continue
    raise RuntimeError("Invalid encrypted token (no matching key found).")
