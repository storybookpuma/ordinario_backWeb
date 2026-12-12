# Scripts

## Isolated API and load checks

Run `python -m scripts.loadtest.checks` for large profiles, queue-independent
readiness checks and provider errors. Run `python -m scripts.loadtest` for
shared reads, or append `--varied` for distinct queries and tracks.
Both commands create their own temporary PostgreSQL, Redis and loopback HTTP
services. See [phase 3](../docs/phase-3.md) for prerequisites and interpretation.

## Isolated recovery check

Run `python -m scripts.rehearse_restore` from `backend/` on Linux with PostgreSQL 15+
and pgcrypto installed. This standalone check creates its own temporary databases
and synthetic history. See the [recovery checklist](../docs/operations.md#isolated-recovery-check).

## Supabase operations

- `encrypt_spotify_tokens.py`: encrypt plaintext Spotify tokens in existing records.
- `import_spotify_history.py`: import a local Spotify history file for a user.
- `maintain_imports.py`: preview/expire abandoned imports and private files (writes only with `--apply`).
- `benchmark_import.py`: synthetic parser/summary benchmark without database/network.

Run from `backend/` after applying all SQL migrations, including
`202609230001_finish_spotify_history_import.sql`. MongoDB migration scripts were removed.
