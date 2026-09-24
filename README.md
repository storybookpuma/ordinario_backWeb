# SongBox Backend

Flask API para SongBox. Se conecta a Supabase (Postgres + Storage) vía API REST, Redis para caché y jobs en background (RQ), y Spotify Web API (spotipy).

## Stack

- Python 3.11, Flask 3.0, Flask-JWT-Extended 4.6, Marshmallow 3.22, spotipy 2.24
- Redis 5+ + RQ 2.1 (jobs: spotify_sync, taste_profile, artist_releases)
- Supabase (Postgres + Storage) vía `SupabaseRestClient`
- `cryptography` (Fernet) para cifrar tokens de Spotify en DB
- Sentry, gunicorn, python-dotenv
- Linter: Ruff (`pyproject.toml`). Tests: unittest

## Setup

```bash
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env  # editar credenciales
python -c "from src.app import app; app.run(port=5000)"
```

Jobs en background:

```bash
rq worker --url "$REDIS_URL" spotify
```

## Estructura

```
src/
├── app.py                 # App Flask + endpoints de auth/search/profile/wrapped/badges/activity
├── config.py              # Configuración (env vars)
├── security.py            # Cifrado Fernet de tokens Spotify
├── spotify_integration.py # OAuth Spotify + refresh de tokens
├── serializers.py         # Serializadores centralizados
├── blueprints/            # Endpoints modulares por feature
│   ├── billing.py         # RevenueCat webhook + status + admin
│   ├── comments.py        # CRUD comentarios + replies + reacciones
│   ├── favorites.py       # Add/remove/list favoritos
│   ├── mobile.py          # /mobile/home, /mobile/profile/me, /mobile/entity/*
│   ├── notifications.py   # Notificaciones
│   ├── ratings.py         # CRUD ratings
│   ├── reviews.py         # CRUD reviews
│   ├── social.py          # Follow/unfollow/block
│   └── spotify_data.py    # Sync, import historial, taste profile, listening dashboard
├── repositories/          # Patrón repositorio (Supabase)
├── services/              # Lógica de negocio (spotify_import, entitlements, etc.)
├── jobs/                  # RQ jobs (spotify_sync, taste_profile, artist_releases)
└── utils/                 # api.py (rate_limit, validators), cache.py, perf.py
```

## Variables de entorno

Ver `.env.example`. Las obligatorias en producción: `JWT_SECRET_KEY`, `SECRET_KEY`, `SUPABASE_URL`, `SUPABASE_SERVICE_ROLE_KEY`, `REDIS_URL`, `SPOTIFY_CLIENT_ID`, `SPOTIFY_CLIENT_SECRET`, `SPOTIFY_REDIRECT_URI`.

## Tests

```bash
python -m unittest discover -s tests
```

## Migraciones SQL

Versionadas en `supabase/migrations/`.

Antes de desplegar cambios del backend, aplicar las migraciones pendientes en orden. En particular,
`202609230001_finish_spotify_history_import.sql` debe estar aplicada antes de habilitar imports:
la publicación y sustitución del historial se realizan en una transacción de Supabase.

## Deploy

Render (`render.yaml`): servicio web (gunicorn) + worker (RQ). Health checks en `/healthz` y `/readyz`.
