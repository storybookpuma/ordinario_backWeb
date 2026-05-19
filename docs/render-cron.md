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
