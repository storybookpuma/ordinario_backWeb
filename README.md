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
La migración `202609230002_profile_social_counts.sql` proporciona conteos sociales en lote y
`202609230003_spotify_import_storage.sql` crea el bucket privado `spotify-imports` usado por
el worker. El bucket debe existir antes de publicar el backend nuevo. Se puede configurar otro
bucket privado mediante `SPOTIFY_IMPORT_BUCKET` si se crea previamente en Supabase.

El import en producción requiere Redis/RQ y guarda temporalmente el archivo en ese bucket.
Después de procesarlo el worker lo elimina. Revisar y eliminar periódicamente objetos huérfanos
en caso de caída del proceso web entre la subida y el encolado. Los resultados sociales
requieren la RPC `profile_social_counts` de la migración anterior.

## Deploy

See [`docs/operations.md`](docs/operations.md) for the verified Supabase state, OAuth release
requirements, daily maintenance, integration tests and infrastructure checks still pending.

Render (`render.yaml`): servicio web (gunicorn) + worker (RQ). Health checks en `/healthz` y `/readyz`.
Ambos servicios usan `APP_ENV=production`; configurar `REDIS_URL`, `CORS_ORIGINS`, las claves
JWT/Fernet y Supabase antes del despliegue. En producción la API no arranca sin Redis y
devuelve 503 si el limitador distribuido deja de estar disponible. Los logs `supabase_http`
incluyen número de llamadas y latencia acumulada por petición; `/readyz` comprueba DB y Redis.
