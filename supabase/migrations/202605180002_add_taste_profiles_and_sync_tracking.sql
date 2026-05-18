alter table public.app_users
  add column if not exists last_spotify_sync_at timestamptz,
  add column if not exists last_taste_profile_computed_at timestamptz;

create table if not exists public.taste_profiles (
  user_id uuid primary key references public.app_users(id) on delete cascade,
  historical_top_artists jsonb not null default '[]'::jsonb,
  current_top_artists jsonb not null default '[]'::jsonb,
  inferred_genres jsonb not null default '[]'::jsonb,
  obsession_tracks jsonb not null default '[]'::jsonb,
  rating_bias jsonb not null default '{}'::jsonb,
  skip_listen_contrast jsonb not null default '{}'::jsonb,
  songbox_vs_spotify_score jsonb not null default '{}'::jsonb,
  core_taste_items jsonb not null default '[]'::jsonb,
  era_summary jsonb not null default '{}'::jsonb,
  insights jsonb not null default '[]'::jsonb,
  source_counts jsonb not null default '{}'::jsonb,
  computed_at timestamptz not null default now(),
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

alter table public.taste_profiles enable row level security;

create index if not exists taste_profiles_computed_at_idx
  on public.taste_profiles(computed_at desc);
