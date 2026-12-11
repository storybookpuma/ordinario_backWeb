import hashlib
import secrets
import smtplib
import ssl
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from urllib.parse import urlsplit

from flask import current_app

RESET_MINUTES = 30


def digest_token(token):
    return hashlib.sha256(token.encode("ascii")).hexdigest()


def mail_configured(config):
    url = urlsplit(config["PASSWORD_RESET_ORIGIN"])
    mode = config["SMTP_SECURITY"]
    return bool(url.hostname and not (url.username or url.password or url.query or url.fragment)
                and url.path in ("", "/") and config["SMTP_HOST"] and config["SMTP_FROM"]
                and (url.scheme == "https" or (url.scheme == "http" and not config["IS_PRODUCTION"]))
                and (mode in ("ssl", "starttls") or (mode == "plain" and not config["IS_PRODUCTION"])))


def deliver_password_link(user_id):
    if not user_id:
        return
    config = current_app.config
    if not mail_configured(config):
        raise RuntimeError("Configura el origen público y el servicio de correo de SongBox.")
    db = current_app.extensions["supabase"]
    user = db.select_one("app_users", id=user_id, columns="email")
    if not user:
        return

    token = secrets.token_urlsafe(32)
    db.upsert_many("password_reset_links", [{
        "user_id": user_id, "digest": digest_token(token),
        "expires_at": (datetime.now(timezone.utc) + timedelta(minutes=RESET_MINUTES)).isoformat(),
    }], on_conflict="user_id")
    url = config["PASSWORD_RESET_ORIGIN"].rstrip("/") + "/account/reset#" + token
    message = EmailMessage()
    message["Subject"] = "Recupera tu contraseña de SongBox"
    message["From"] = config["SMTP_FROM"]
    message["To"] = user["email"]
    message.set_content(
        f"Abre este enlace para elegir una contraseña nueva de SongBox:\n\n{url}\n\n"
        f"Caduca en {RESET_MINUTES} minutos y puedes usarlo una sola vez. "
        "Si no pediste este cambio, puedes ignorar el correo."
    )
    mode = config["SMTP_SECURITY"]
    connection = (smtplib.SMTP_SSL(config["SMTP_HOST"], config["SMTP_PORT"], timeout=10,
                                   context=ssl.create_default_context()) if mode == "ssl"
                  else smtplib.SMTP(config["SMTP_HOST"], config["SMTP_PORT"], timeout=10))
    with connection as smtp:
        if mode == "starttls":
            smtp.starttls(context=ssl.create_default_context())
        if config["SMTP_USERNAME"]:
            smtp.login(config["SMTP_USERNAME"], config["SMTP_PASSWORD"])
        smtp.send_message(message)


def run_password_mail(user_id):
    from ..app import app
    with app.app_context():
        deliver_password_link(user_id)
