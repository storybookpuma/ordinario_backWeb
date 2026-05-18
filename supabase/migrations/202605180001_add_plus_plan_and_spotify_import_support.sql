alter table public.app_users
  add column if not exists plan text not null default 'free' check (plan in ('free', 'plus')),
  add column if not exists plus_expires_at timestamptz;

alter table public.spotify_import_batches
  add column if not exists summary jsonb not null default '{}'::jsonb;

create unique index if not exists music_entities_type_spotify_id_key
  on public.music_entities(entity_type, spotify_id)
  where spotify_id is not null;

create index if not exists music_signals_user_source_type_occurred_idx
  on public.music_signals(user_id, source, signal_type, occurred_at desc);

create index if not exists music_signals_import_batch_idx
  on public.music_signals(import_batch_id);
