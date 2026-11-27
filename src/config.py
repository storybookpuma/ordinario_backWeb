import os


def _required_env(name):
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def _csv_env(name, default=""):
    raw_value = os.getenv(name, default)
    return [item.strip() for item in raw_value.split(",") if item.strip()]


class Config:
    APP_ENV = os.getenv("APP_ENV") or os.getenv("FLASK_ENV") or os.getenv("ENV", "development")
    IS_PRODUCTION = APP_ENV.lower() == "production"
    JWT_SECRET_KEY = _required_env("JWT_SECRET_KEY")
    SECRET_KEY = _required_env("SECRET_KEY")
    MAX_CONTENT_LENGTH = int(os.getenv("MAX_CONTENT_LENGTH", 30 * 1024 * 1024))
    PROFILE_IMAGE_MAX_BYTES = int(os.getenv("PROFILE_IMAGE_MAX_BYTES", 5 * 1024 * 1024))
    SPOTIFY_IMPORT_MAX_CONTENT_LENGTH = int(os.getenv("SPOTIFY_IMPORT_MAX_CONTENT_LENGTH", 30 * 1024 * 1024))
    SPOTIFY_IMPORT_BUCKET = os.getenv("SPOTIFY_IMPORT_BUCKET", "spotify-imports")
    UPLOAD_FOLDER = os.getenv("UPLOAD_FOLDER", "static/uploads/profile_pictures")
    CORS_ORIGINS = _csv_env("CORS_ORIGINS")
    FRONTEND_DEEP_LINK = os.getenv("FRONTEND_DEEP_LINK", "frontsb://login")
    SPOTIFY_STATE_MAX_AGE_SECONDS = int(os.getenv("SPOTIFY_STATE_MAX_AGE_SECONDS", 600))
    SPOTIFY_EXCHANGE_CODE_MINUTES = int(os.getenv("SPOTIFY_EXCHANGE_CODE_MINUTES", 10))
    CREATE_DB_INDEXES = os.getenv("CREATE_DB_INDEXES", "true").lower() == "true"
    SUPABASE_URL = os.getenv("SUPABASE_URL")
    SUPABASE_PUBLIC_URL = os.getenv("SUPABASE_PUBLIC_URL")
    SUPABASE_SERVICE_ROLE_KEY = os.getenv("SUPABASE_SERVICE_ROLE_KEY")
    TOKEN_ENCRYPTION_KEY = os.getenv("TOKEN_ENCRYPTION_KEY")
    TOKEN_ENCRYPTION_KEY_PREVIOUS = os.getenv("TOKEN_ENCRYPTION_KEY_PREVIOUS")
    REDIS_URL = os.getenv("REDIS_URL")
    REVENUECAT_WEBHOOK_AUTH_KEY = os.getenv("REVENUECAT_WEBHOOK_AUTH_KEY")
    REVENUECAT_API_KEY = os.getenv("REVENUECAT_API_KEY")
    REVENUECAT_PLUS_ENTITLEMENT_ID = os.getenv("REVENUECAT_PLUS_ENTITLEMENT_ID", "plus")
    REVENUECAT_PROJECT_ID = os.getenv("REVENUECAT_PROJECT_ID")
    ADMIN_API_KEY = os.getenv("ADMIN_API_KEY")


if Config.IS_PRODUCTION and not Config.REDIS_URL:
    raise RuntimeError("REDIS_URL is required in production for distributed rate limiting and caching.")
