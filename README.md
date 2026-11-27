# SongBox Backend

Flask API para SongBox. Se conecta a Supabase (Postgres + Storage) vía API REST, Redis para caché y jobs en background (RQ), y Spotify Web API (spotipy).

## Stack

- Python 3.11, Flask 3.0, Flask-JWT-Extended 4.6, Marshmallow 3.22, spotipy 2.24
- Redis 5+ + RQ 2.1 (jobs: spotify_sync, taste_profile, artist_releases)
- Supabase (Postgres + Storage) vía `SupabaseRestClient`
- `cryptography` (Fernet) para cifrar tokens de Spotify en DB
- Sentry, gunicorn, python-dotenv
- Linter: Ruff (`pyproject.toml`). Tests: unittest

## Desarrollo local

Con las dependencias instaladas en `backend/.venv-local` y `frontend/node_modules`, ejecuta
desde `backend`:

```sh
.venv-local/bin/python -m scripts.local_dev dev
```

El comando reutiliza los procesos locales disponibles o inicia Supabase, Redis, Flask y
el worker según sea necesario. Comprueba Postgres mediante PostgREST, Redis y `/readyz`
antes de iniciar Expo Go en el puerto 8082. Si Metro ya sirve SongBox, muestra la dirección
del proyecto. Usa `dev --check` para comprobar el entorno sin abrir procesos, o
`dev --host IP_LOCAL` para elegir una interfaz concreta. Ctrl+C detiene los procesos que
inició ese comando. Supabase se administra con su propia CLI.

Consulta la [guía local de SongBox](../README.md#desarrollo-local) para preparar las
dependencias por primera vez.

### Vincular Spotify desde Expo Go

1. En el [panel de Spotify para desarrolladores](https://developer.spotify.com/dashboard), crea o abre una app Web API y registra `http://127.0.0.1:5000/callback` como URI de retorno. En [modo de desarrollo](https://developer.spotify.com/documentation/web-api/concepts/quota-modes), el propietario necesita Premium y la cuenta de prueba debe estar autorizada en el panel.
2. Guarda `SPOTIFY_CLIENT_ID`, `SPOTIFY_CLIENT_SECRET` y `SPOTIFY_REDIRECT_URI=http://127.0.0.1:5000/callback` en `backend/.env.local`. Reinicia el entorno de desarrollo para que lea los valores.
3. En SongBox, elige **Conectar Spotify** después del registro o desde **Ajustes**. Abre en tu computadora la dirección que te muestra el teléfono e introduce el código. Autoriza Spotify en el navegador y vuelve a SongBox.

`scripts.local_dev dev` inicia el retorno en loopback si la API que usa el teléfono escucha en la IP de la red local. Si inicias los procesos por separado, abre otra terminal en `backend` y ejecuta `.venv-local/bin/python -m scripts.local_dev spotify-callback`. El navegador de la computadora usa el retorno en loopback y el teléfono sigue hablando con Flask por la red local. Para un retorno alojado, registra su URL HTTPS en el panel de Spotify y configura ese mismo valor en `SPOTIFY_REDIRECT_URI`.

## Estructura

```
src/
├── app.py                 # Fábrica Flask y rutas de auth, perfil, wrapped y badges
├── config.py              # Configuración (env vars)
├── security.py            # Cifrado Fernet de tokens Spotify
├── spotify_integration.py # OAuth Spotify + refresh de tokens
├── serializers.py         # Serializadores centralizados
├── blueprints/            # Endpoints modulares por feature
│   ├── activity.py         # /activity
│   ├── billing.py         # RevenueCat webhook + status + admin
│   ├── comments.py        # CRUD comentarios + replies + reacciones
│   ├── favorites.py       # Add/remove/list favoritos
│   ├── mobile/            # Rutas móviles de Inicio, Perfil, Detalle y Mantenimiento
│   ├── notifications.py   # Notificaciones
│   ├── ratings.py         # CRUD ratings
│   ├── reviews.py         # CRUD reviews
│   ├── search.py          # /search
│   ├── social.py          # Follow/unfollow/block
│   ├── spotify_data.py    # Sync, import historial, taste profile, listening dashboard
│   └── videos.py          # /videos
├── repositories/          # Patrón repositorio (Supabase)
├── services/              # Búsqueda, catálogo, importación Spotify, permisos Plus
├── jobs/                  # RQ jobs (spotify_sync, taste_profile, artist_releases)
└── utils/                 # Validaciones, caché, sesión y métricas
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
