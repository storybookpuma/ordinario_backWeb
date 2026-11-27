# Operations and release checklist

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

## Release order

1. Back up the database; verify backup retention/restore procedure in Supabase Dashboard.
2. Compare all repository migrations with the target catalog. Apply pending ones in order.
3. Stop/drain old Spotify import workers: their argument format and staging contract changed.
4. Deploy API and worker from the same backend commit.
5. Release the frontend using authenticated `POST /auth/spotify/link/start` and `POST /auth/spotify/link/status`.
   Keep the prior authenticated `/auth/spotify/start` and `/auth/spotify/exchange` endpoints while existing clients may call them. The old email-state flow is unsupported.
6. Verify `/readyz`, one test login + Spotify reconnect, import and ownership checks.

## Required infrastructure

- `APP_ENV=production`; JWT_SECRET_KEY, SECRET_KEY, TOKEN_ENCRYPTION_KEY are stable secrets.
- `SPOTIFY_REDIRECT_URI` is the registered HTTPS callback; do not derive it from forwarded headers.
- `REDIS_URL` must use persistent Redis with **noeviction** for JWT revocations, OAuth and RQ.
  Do not run FLUSHDB or clear the shared cache on a live environment.
  Separate caches from security/queue storage before allowing eviction or adding heavy workloads.
- Render web and RQ worker share the same Redis, Supabase and encryption settings.
- `CORS_ORIGINS` required. Configure it on the worker too because it imports the Flask app.
- `DATABASE_PROVIDER` was removed from the blueprint: the repository factory is Supabase-only.
- `spotify-imports` is private. No client-side bucket policies or service keys in frontend.
- RQ jobs: queued TTL one hour, import timeout 30 minutes; no automatic import retry after an ambiguous commit.
  Failed uploads can be submitted again; completed batch publication is idempotent.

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

## Render discovery

The local frontend env points to `ordinario-backweb-1.onrender.com`, while the fallback used
`songbox-ordinario.onrender.com`. On inspection the first timed out at 20s and the second
returned 404 for both readiness routes. Neither result confirms a healthy current deployment.
Verify services/Redis/worker in Render Dashboard before deploying; repository YAML is desired
configuration, not proof of provisioned infrastructure.
