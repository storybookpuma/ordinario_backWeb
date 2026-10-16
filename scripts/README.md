# Scripts

Operational scripts for Supabase-only runtime:

- `encrypt_spotify_tokens.py`: encrypt plaintext Spotify tokens in existing records.
- `import_spotify_history.py`: import a local Spotify history file for a user.
- `maintain_imports.py`: preview/expire abandoned imports and private files (writes only with `--apply`).
- `benchmark_import.py`: synthetic parser/summary benchmark without database/network.

Run from `backend/` after applying all SQL migrations, including
`202609230001_finish_spotify_history_import.sql`. MongoDB migration scripts were removed.
