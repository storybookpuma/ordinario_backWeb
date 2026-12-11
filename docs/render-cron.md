# Render Cron Jobs

Set `BACKFILL_SECRET` on the backend service and reuse the same value in Render Cron job headers.

## Backfill incomplete Spotify metadata

Runs incremental metadata/image enrichment outside request paths.

```bash
curl -X POST https://YOUR_BACKEND/mobile/admin/backfill-entities \
  -H "Content-Type: application/json" \
  -H "X-Backfill-Secret: $BACKFILL_SECRET" \
  -d '{"limit":25,"scanLimit":250}'
```

Suggested schedule: every 10-15 minutes for the first few days, then hourly.

## Prewarm mobile home cache

Warms Redis for recently active users so first app open after deploy does not pay the full Spotify/DB cost.

```bash
curl -X POST https://YOUR_BACKEND/mobile/admin/prewarm \
  -H "Content-Type: application/json" \
  -H "X-Backfill-Secret: $BACKFILL_SECRET" \
  -d '{"limit":10}'
```

Suggested schedule: every 5-10 minutes while traffic is active, otherwise every 15-30 minutes.

## Actualizar la selección regional de Inicio

El comando prepara un documento temporal por mercado. En la vista previa el
Redis es local. Para una eventual publicación, autoriza primero el caso de uso
de Spotify y elige un proceso con las credenciales de la API y el Redis de su
entorno.

```sh
flask --app src.app:create_app refresh-regional-discovery --market MX
flask --app src.app:create_app refresh-regional-discovery --market ES
```

Programa la actualización fuera de las solicitudes de los usuarios. La prueba
local la ejecuta cada 10 minutos para una caducidad de 15 minutos. Se consultan
hasta ocho nombres editoriales y una página de lanzamientos por artista
identificado. Una falla conserva la última versión únicamente hasta su
expiración. Un 429 pausa las consultas nuevas de Inicio según `Retry-After`.
Las visitas con una selección vigente consultan Redis y el modelo local.
Inicio rota los artistas y los álbumes de catálogo de la selección una vez por
día (UTC). Los estrenos conservan su prioridad. Si falta una selección de un
mercado editorial, el catálogo general queda en Explorar.
