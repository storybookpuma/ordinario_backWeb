# Operations and release checklist

See [Phase 3 measurements and operating checks](phase-3.md) for the isolated
load and failure tests, the two new SQL functions used by profile endpoints,
and the checks still required on staging.

## Verified on 2026-10-16

- Supabase project: `urdcalvkgrbwyjwmktmj` (contains existing users; treat as live).
- Applied missing billing, import publication, social counts and private Storage migrations.
- Reconciled activity_feed with user_id/comment_id, revoked anon/authenticated table grants.
- Removed only the two exact duplicate non-constraint indexes for follows/favorites.
- Added isolated import staging: partial imports cannot reach user-facing readers.
- Real Postgres tests of isolation, invalid publication, replace and replay passed in a rolled-back transaction.
- Real Postgres tests of batch social counts and expiry of abandoned staging passed with rollback.
- Remote migration timestamps differ from repository filenames (historical MCP application).
  Compare names AND definitions; do not blindly run `db push` or mark unknown migrations applied.

## Isolated recovery check

Run `python -m scripts.rehearse_restore` from this repository as an unprivileged Linux user
with Python 3.11+ and PostgreSQL 15+ including pgcrypto. Check that `pg_config --bindir`
points to the matching server tools. CI also runs this check on pull requests.

The script creates two private temporary clusters with Unix sockets and TCP disabled.
It accepts no connection string, credentials, dump path or other arguments. The fixture
supplies the three Supabase roles and only the bucket columns used by these migrations.

1. Apply migrations in filename order, inserting a synthetic two-account history before
   the first catalog migration. Verify 32 references including a rating-only cover,
   reviews, replies, reactions, favorites, account deletion with rollback, and ranking
   and activity results under the service role.
2. Run the database contracts, calculate table fingerprints and the schema hash, dump
   the database with `pg_dump -Fc`, then stop the source. Verify the archive checksum
   and restore to a fresh cluster with `pg_restore --single-transaction --exit-on-error`.
3. Compare schema, grants, row counts and SHA-256 fingerprints for all public and storage
   tables. Run the same contracts again. Any error fails CI. Temporary files are discarded.

### Remaining checks on a separate Supabase staging project

- Identify the matching backend and frontend commits. Compare migration names and SQL
  definitions with the destination before making changes. Keep a verified original backup.
- With an authorized, sanitized copy, measure actual downtime and recovery time. Verify
  roles, RLS, functions and row counts. Exercise the API with new and returning test users.
- Restore Storage objects separately. Verify access and hashes for a sample of avatar
  files and private objects. Database metadata and artwork URLs do not prove that the
  underlying files are available.
- Recreate only staging configuration for the web service, Redis, workers and mail.
  Check readiness, queue processing and recovery alerts. Do not deliver old jobs or mail
  to real users. Record discrepancies and keep production untouched until resolved.

## Release order

1. Back up the database; verify backup retention/restore procedure in Supabase Dashboard.
2. Compare all repository migrations with the target catalog. Apply pending ones in order.
3. Drain workers using any pre-staging import job format before changing the job implementation. For the queue split alone, keep the existing compatible worker running.
4. Deploy API and workers from the same backend commit; follow the queue migration order below.
5. Release the frontend using authenticated `POST /auth/spotify/link/start` and `POST /auth/spotify/link/status`.
   Keep the prior authenticated `/auth/spotify/start` and `/auth/spotify/exchange` endpoints while existing clients may call them. The old email-state flow is unsupported.
6. Verify `/readyz`, one test login + Spotify reconnect, import and ownership checks.

## Required infrastructure

- `APP_ENV=production`; JWT_SECRET_KEY, SECRET_KEY, TOKEN_ENCRYPTION_KEY are stable secrets.
- `SPOTIFY_REDIRECT_URI` is the registered HTTPS callback; do not derive it from forwarded headers.
- `REDIS_URL` must use persistent Redis with **noeviction** for JWT revocations, OAuth and RQ.
  Do not run FLUSHDB or clear the shared cache on a live environment.
  Separate caches from security/queue storage before allowing eviction or adding heavy workloads.
- Render web and both RQ workers share the same Redis, Supabase and encryption settings.
- `CORS_ORIGINS` required. Configure it on both workers too because it imports the Flask app.
- `DATABASE_PROVIDER` was removed from the blueprint: the repository factory is Supabase-only.
- `spotify-imports` is private. No client-side bucket policies or service keys in frontend.
- RQ jobs: queued TTL one hour, import timeout 30 minutes; no automatic import retry after an ambiguous commit.
  Keep `--with-scheduler` on both Spotify workers so interval-based RQ retries are promoted back to the queue.
  Failed uploads can be submitted again; completed batch publication is idempotent.

## Spotify queue rollout and rollback

- `songbox-worker` listens to `account-mail` first and `spotify` second. It processes recovery mail and supported short jobs. Keep it running while older jobs drain.
- `songbox-import-worker` listens only to `spotify-imports`: new history import jobs. The queue name is independent of the private Storage bucket, even if they currently share a name.
- **Roll out:** provision the dedicated worker first, with the same Redis URL/database and Supabase, Storage, JWT, CORS and token-encryption settings as the current worker. Confirm both workers have live heartbeats and the new one listens only to its new queue. Then deploy the API that routes uploads there. Do not move, discard or duplicate existing jobs. Import status looks up the job UUID in shared Redis and checks job type/ownership regardless of queue.
- **Rollback:** restore the earlier API routing first (new uploads return to `spotify`). Keep both workers and their credentials until the new import queue's queued, running, deferred and scheduled jobs are drained. Preserve Redis and job TTLs; do not clear either queue or re-enqueue uploaded history blindly. Remove the extra worker only after the drain if rolling back the architecture.
- **Local:** `python -m scripts.local_dev dev` starts either missing worker; start them individually with `worker` and `import-worker`. With no Redis in explicitly local/dev mode, the existing synchronous import still works.
- Monitor heartbeat plus oldest queued job age on both lanes after rollout; a healthy shared Redis alone does not prove an import worker is running.

## Spotify sync outcomes

Only a completed sync advances the last-successful-sync timestamp. Partial
work retains saved records and reports per-section status. New clients read
the sync outcome in the inline response or the finished job's result, not
from the outer worker status alone. A Spotify 429 stops the rest of that
sync and applies a per-account Retry-After cooldown; this is not a global
Spotify quota limiter. The provider-page cap for large saved/followed
libraries is reported as partial, not a complete copy. Catalog rows are
inserted in batches without replacing existing metadata; signal writes
remain per item. In staging, test a full sync and a partial provider fixture,
then verify that only the full sync advances the timestamp.

## Read-model checks

- Activity requires the `202611270001_activity_feed_keyset.sql` migration before releasing the API. The older RPC stays in place for Home. Apply the new function and indexes first, confirm PostgREST sees the function, then test two consecutive pages with tied timestamps and a blocked account. On a populated database review index build impact before scheduling the deployment.
- Consumers must treat `nextCursor` as opaque. Existing timestamp-only cursors can still resume at a strict time boundary; restart at the first page to recover any ties that an old cursor could not encode.
- Community ranking uses the complete ratings aggregation, with deterministic entity-ID tie breaks in `202611270002_deterministic_community_ranking.sql`. It uses shared catalog metadata, not the logged-in user's Spotify connection. If the ranking RPC fails, Charts returns 503 and Home keeps the other sections with `topRatedUnavailable`.
- The three profile views read exact favorite, follower and following totals from storage. Preview lengths are not totals.
- Taste Profile reflects ratings/favorites that still exist and the latest review per item, not old events. Its Spotify comparisons use the recorded imported top-track sample, not the whole archive. Already saved profiles adopt the new calculation at the next normal recompute; no historical listening data is modified.
- Wrapped uses half-open UTC month ranges. Rating metrics and top artists are month-scoped; the existing `favoritesCount` and `favoritesByType` remain lifetime totals.
- Spotify link/unlink, sync and import invalidate per-user view caches after writing. Verify both API and worker point to the same Redis instance in staging. Unlink does not delete imported history.
- Use a provider fixture to check that search still returns local matches when Spotify is unavailable. Local and provider offsets are supported, but a result mixing the two sources is not a frozen snapshot across pages.

## API and local-data compatibility

- Taste Wall shares selection, deduplication, counts and cursor logic across `GET /taste/wall` and `/mobile/profile/me`. The standalone API still includes item `strength`. The profile preview still omits it and uses album metadata as a fallback name. Do not merge these public response shapes.
- Before retiring a route absent from the current app (for example `/taste/wall`, `/reviews` or `/get_user_rating`) identify its older clients, scripts and external callers. Inspect aggregate, route-only usage over the supported client window without logging user data, publish a replacement and deprecation window, and verify the previous supported app release. Low traffic alone does not prove that a webhook, cron route or auth callback is obsolete.
- Keep search response aliases, the legacy Home cache reader and navigation aliases until an upgrade from a supported previous installation is tested. Keep applied migration history; retire neither a bootstrap alias nor compatibility paths based on an internal reference search alone.

## SongBox Plus / RevenueCat

Apply `202611270003_reconcile_revenuecat_entitlements.sql` before releasing this backend. The RPC is service-role only. Set `REVENUECAT_WEBHOOK_AUTH_KEY`, a RevenueCat v1 secret API key in `REVENUECAT_API_KEY`, and the exact entitlement identifier in `REVENUECAT_PLUS_ENTITLEMENT_ID` (default `plus`). Confirm the webhook URL is `/billing/webhook/revenuecat` and that the app identifies customers with their SongBox UUID. Never use real customer IDs in local fixtures.

Webhook deliveries and authenticated sync both reconcile a current Customer Info snapshot. A delivery ID is applied once per account, and an earlier snapshot cannot replace a later one, even across concurrent web and sync workers. Transfers reconcile each known SongBox account separately. Active manual grants remain in place. Network/DB/malformed snapshot failures return 503 without acknowledging a failed write. An authenticated dashboard TEST event only verifies delivery; it does not exercise access changes.

In a sandbox or test RevenueCat project, verify renewal, delayed expiry, duplicate delivery, outage/retry and account transfer; then verify the resulting state through `/billing/status`. In production, sandbox webhooks are ignored. If customer info cannot distinguish a live entitlement from sandbox data, the backend leaves the current state unchanged and returns a retryable error. Keep test and live users/config separated. This change does not create charges, products, or hosted configuration.

## Daily maintenance (Render Cron or equivalent)

From the backend directory with the same environment as the worker:

```sh
python -m scripts.maintain_imports              # preview stale-file count, no writes
python -m scripts.maintain_imports --apply      # expire incomplete batches and remove files older than 48h
```

Schedule the apply command daily after reviewing the preview. Never reduce retention below
the maximum queue/runtime window; the script enforces a 24-hour floor.
The cron itself has not been provisioned: Render account access is required.

## Verification

Application startup does not create indexes or other schema objects. Apply the versioned Supabase migrations before booting a new environment. Profile images are written to Supabase Storage; the legacy local uploads directory is not used for new writes.

```sh
python -m unittest discover -s tests
REDIS_TEST_URL=redis://localhost:6379/15 python -m unittest discover -s tests
ruff check --select F821,F822,F823 src tests scripts
psql -v ON_ERROR_STOP=1 "$TEST_DATABASE_URL" -f tests/operational_contract.sql
```

Use a dedicated test Redis database. SQL test requires the application migrations and a
test/admin DB connection. It does not insert real Spotify data and rolls back all writes.

## Monitoring and acceptance

- Alert on readiness failure, elevated 5xx, worker heartbeat loss, failed imports and queue age > 5 minutes.
- Track `supabase_http` calls/duration and `songbox.perf` endpoint latency; investigate p95 regressions.
- Load-test staging with representative data and unique tracks, not the live Spotify API.
  Record API p50/p95/p99, RSS, queue age, DB calls and Redis memory at agreed concurrent-user targets.
- Perform a restore drill in a separate project. Backup availability, Render runtime, Redis persistence,
  alerts and load capacity still require live infrastructure/account validation.
- Parser smoke benchmark: `python -m scripts.benchmark_import --plays 100000` processed
  100k unique tracks in ~1.7s with ~27 MiB sampled RSS on the development host. This uses
  sink repositories: it is NOT a production throughput or concurrent-user capacity claim.
- Backend pinned dependencies were updated and pip-audit reports no known issues for those
  pins at review time. Frontend `npm audit fix` removed compatible advisories (including Axios
  and the critical shell-quote finding); Expo/Jest transitive advisories still require an SDK/tooling
  upgrade plan. Never use `npm audit fix --force` to downgrade Expo or bypass native compatibility.

## Journal date jump compatibility

Install migration 202611280003 before using the current Journal API if it is
not already installed. The date jump itself adds no migration. Deploy the
backend before enabling the updated clients: the first authenticated
/profile/journal request can send before as a timezone-qualified RFC3339
instant. The bound is exclusive, and the response echoes it as appliedBefore.
Send only kind and the returned cursor for later pages, never before with a
cursor. Older unbounded clients keep the previous response contract. Updated
clients should show a recoverable error if the server does not confirm the
date bound rather than displaying an unfiltered timeline as filtered.

## Local read-path baseline (second audit)

The Home fixture used 12,000 ratings, 600 catalog rows, local PostgreSQL 18 /
PostgREST / Redis, and a 35 ms synthetic Spotify adapter. Ten concurrent cold
requests for one account changed from ten feed builds to one; application-level
requests still return the same personalized document. The warm run made no
PostgREST or Spotify requests. Misses for distinct accounts do not share
personalized work. This local benchmark does not establish production latency
or capacity; confirm with 1/10/50 users in staging before changing query budgets.

Home cache waiters can read the winner's response without taking its lock.
The wait budget is 450 ms (Redis transport latency is additional). Past that
budget Home retains its existing read path, but the contender does not overwrite
the winning cache. The mobile_home events distinguish cache hits, coalesced hits
and fallback after a coalescing timeout.

Cold Home requests from distinct viewers reuse only public catalog rows and a
community song ranking (up to 30 seconds). Personalized activity, Spotify
responses, provider-assisted enrichment, recommendations and reading history
are never put into that shared snapshot. A successful song rating advances
the projection namespace; failed rankings are not shared. Reused input age
is subtracted from the existing private response TTL. Existing cached private
responses continue to use their original invalidation and TTL rules.
In the same local fixture, 20 cold accounts returned identical complete JSON
before/after while total PostgREST calls fell from 180 to 104, including
top-rated queries from 20 to 1. Spotify still runs once per cold account.

Activity still reloads block relationships in both directions on every
request, through a single PostgREST call. With 24,000 seeded events, PostgREST
calls per request changed from 5 to 4 on the cold path and 2 to 1 with both
caches warm. The order and cursor contract are unchanged. Validate both feed
scopes and immediate block/unblock in staging. Do not cache the block graph
independently or treat missing graph data as an empty block list.

## Render discovery

The local frontend env points to `ordinario-backweb-1.onrender.com`, while the fallback used
`songbox-ordinario.onrender.com`. On inspection the first timed out at 20s and the second
returned 404 for both readiness routes. Neither result confirms a healthy current deployment.
Verify services/Redis/worker in Render Dashboard before deploying; repository YAML is desired
configuration, not proof of provisioned infrastructure.


## Launch mode without linking Spotify

This is a release configuration, not a production migration or permission from Spotify.

- Set `SPOTIFY_PERSONAL_FEATURES=false` for the backend and workers, and build the
  frontend with `EXPO_PUBLIC_SPOTIFY_PERSONAL_FEATURES=false`. Only isolated test fixtures exercise the legacy flows. The
  personal OAuth, playback polling, sync, archive import, and derived Plus features
  stay off; unlinking remains available and the monthly recap uses first-party
  ratings and favorites. The public Diary filters provider plays before paging.
- Apply `202612090001_catalog_item_identity.sql` and
  `202612090002_public_journal_own_activity.sql` to an isolated staging database
  before exercising this mode. The first migration backfills stable internal IDs
  and provider aliases, but existing client routes still use their compatible
  external IDs. It is not a MusicBrainz migration or a cross-provider matching system.
- Search provider results use a shared short-lived cache for the app token and
  account-scoped provider cache for linked sessions. Failed/limited searches do
  not become successful empty provider cache entries. Home shares only the app's
  public releases; account-specific portions are still scoped to the viewer.
  Provider search, detail and discography reads no longer hydrate persistent
  catalog rows. In release mode new review/rating/favorite writes do not copy
  client-supplied catalog presentation metadata.
- Before public launch: confirm Spotify's authorization for display use and
  verify the client tier; finish per-item attribution, links and unmodified
  artwork; clear the chosen public name, verify the real unlinked iPhone
  workflow, and review retention/remediation of legacy catalog and linked-user
  data with a backup and explicit approval. Neither the flags nor the
  migrations purge legacy data. Do not send the release to production based
  only on the isolated test results.

El [checklist de lanzamiento público](public-release-checklist.md) detalla acceso, diseño, retención, pruebas y decisiones pendientes. La referencia vigente para la solicitud pública es el nivel Business anunciado en diciembre de 2026.

Consulta la [guía de acceso Business y tratamiento de datos](spotify-business.md) antes de actualizar la API. La migración `202612110006_spotify_privacy.sql` es necesaria para la desvinculación y el borrado de importaciones.

### Baja de cuenta

Aplica la migración `202612100001_account_deletion.sql` antes de desplegar la API y
el cliente. La página pública que acepta solicitudes autenticadas está en
`/account/delete` del origen HTTPS de la API. Ajustes utiliza `DELETE /account`.
La baja elimina en una transacción la cuenta, sus relaciones y sus publicaciones.
Las copias de seguridad siguen la política de retención del entorno. La baja de
SongBox y la cancelación de una suscripción en la tienda son operaciones distintas.

La API intenta limpiar cachés, avatar y archivos temporales al confirmar la baja.
Programa `flask --app src.app retry-account-cleanup` periódicamente en el entorno de
la API y supervisa su código de salida. Cada ejecución procesa hasta 100 solicitudes.
Las filas pendientes en `account_deletion_cleanup` permiten reintentar tras fallos
de Storage o Redis. Verifica la lectura y eliminación en ambos buckets con una
cuenta ficticia antes de publicar la URL en las tiendas.

### Recuperación de contraseña

Aplica `202612100002_password_recovery.sql` antes de actualizar API y worker.
Configura en ambos `PASSWORD_RESET_ORIGIN` (origen HTTPS de la API accesible
desde el teléfono), `SMTP_HOST`, `SMTP_PORT`, `SMTP_SECURITY`,
`SMTP_FROM` y, si el servidor exige autenticación, `SMTP_USERNAME` y
`SMTP_PASSWORD`. Usa un remitente autorizado por tu servicio. Se admiten
STARTTLS (`starttls`) y TLS implícito (`ssl`). Solo en desarrollo se admite
`plain` con un receptor de pruebas. Para probar desde iPhone, el origen local
debe usar la dirección LAN del backend.

El worker corto de Render escucha `account-mail` y `spotify`. En local
arráncalo con `rq worker --with-scheduler --url "$REDIS_URL" account-mail spotify`.
Supervisa la antigüedad y los fallos de la cola. Una petición aceptada significa
que se procesará la solicitud. El envío depende del worker y del servidor SMTP.

La URL del correo abre el formulario de la API en el navegador. El secreto viaja
en el fragmento y se envía al servidor al confirmar la nueva contraseña.
PostgreSQL guarda su resumen, comprueba el vencimiento de 30 minutos y consume
el enlace junto con el cambio en una transacción. Un nuevo correo reemplaza
el enlace anterior. Comprueba la recepción en un buzón del entorno de destino.

### Moderación de reseñas

Aplica `202612110001_review_moderation.sql` antes de actualizar la API y el cliente.
Para asignar la cola, un administrador agrega el UUID de una cuenta existente
a `public.review_moderators(user_id)` desde el entorno de administración.
Para retirar el permiso, elimina esa fila. La API comprueba el permiso al leer
la cola y PostgreSQL lo vuelve a comprobar al decidir. Asigna una persona
responsable de revisar **Ajustes → Reportes de reseñas**.

El moderador ve hasta 30 pendientes, primero los más antiguos. Los casos propios
se reservan para otro moderador. Cada decisión requiere un motivo que podrá leer
quien reportó. Al retirar una reseña, su autor también puede consultar el motivo.
La retirada elimina el hilo con sus respuestas y reacciones, quita la reseña
fijada y deja la calificación independiente. La desestimación conserva el hilo.
La tabla de reportes registra decisión, moderador y fecha. El historial en el
cliente muestra los 30 reportes más recientes. Para verificar ambos recorridos
en infraestructura desechable, ejecuta la prueba `test_moderation_workflow.py`
con `SONGBOX_MODERATION_QA=isolated`.

### Reportes de perfiles y usuarios bloqueados

Aplica `202612110002_profile_safety.sql` antes de actualizar la API y el cliente.
Desde un perfil, una persona con sesión iniciada puede reportar el nombre, el
avatar u otro problema aunque la cuenta no haya publicado reseñas. El reporte
se consulta en Ajustes → Reportes. Un moderador ajeno al caso puede revisar el
nombre, el avatar y el motivo, y registrar una revisión o una desestimación.
El reporte por sí solo conserva la cuenta y sus publicaciones.

Ajustes → Usuarios bloqueados lista los bloqueos iniciados por la cuenta actual.
Un bloqueo quita los seguimientos en ambas direcciones. Desbloquear habilita
de nuevo el seguimiento solamente si la otra cuenta tampoco mantiene un bloqueo.
Los enlaces de perfiles públicos siguen siendo consultables sin sesión.
