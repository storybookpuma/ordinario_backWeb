create extension if not exists "pgcrypto";

create table if not exists public.app_users (
  id uuid primary key default gen_random_uuid(),
  username text not null unique,
  email text not null unique,
  password_hash text not null,
  profile_picture text not null default '/static/uploads/profile_pictures/default_picture.png',
  spotify_access_token text,
  spotify_refresh_token text,
  spotify_token_expires_at bigint,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create table if not exists public.favorites (
  id uuid primary key default gen_random_uuid(),
  user_id uuid not null references public.app_users(id) on delete cascade,
  entity_type text not null check (entity_type in ('song', 'album', 'artist')),
  entity_id text not null,
  name text,
  image text,
  created_at timestamptz not null default now(),
  unique (user_id, entity_type, entity_id)
);

create table if not exists public.comments (
  id uuid primary key default gen_random_uuid(),
  entity_type text not null check (entity_type in ('profile', 'song', 'album', 'artist')),
  entity_id text not null,
  user_id uuid not null references public.app_users(id) on delete cascade,
  comment_text text not null,
  created_at timestamptz not null default now()
);

create table if not exists public.comment_reactions (
  id uuid primary key default gen_random_uuid(),
  comment_id uuid not null references public.comments(id) on delete cascade,
  user_id uuid not null references public.app_users(id) on delete cascade,
  reaction text not null check (reaction in ('like', 'dislike')),
  created_at timestamptz not null default now(),
  unique (comment_id, user_id)
);

create table if not exists public.ratings (
  id uuid primary key default gen_random_uuid(),
  user_id uuid not null references public.app_users(id) on delete cascade,
  entity_type text not null check (entity_type in ('song', 'album', 'artist')),
  entity_id text not null,
  rating int not null check (rating between 1 and 10),
  created_at timestamptz not null default now(),
  unique (user_id, entity_type, entity_id)
);

create table if not exists public.follows (
  follower_id uuid not null references public.app_users(id) on delete cascade,
  following_id uuid not null references public.app_users(id) on delete cascade,
  created_at timestamptz not null default now(),
  primary key (follower_id, following_id),
  check (follower_id <> following_id)
);

create table if not exists public.user_blocks (
  blocker_id uuid not null references public.app_users(id) on delete cascade,
  blocked_id uuid not null references public.app_users(id) on delete cascade,
  created_at timestamptz not null default now(),
  primary key (blocker_id, blocked_id),
  check (blocker_id <> blocked_id)
);

create table if not exists public.content_reports (
  id uuid primary key default gen_random_uuid(),
  reporter_id uuid not null references public.app_users(id) on delete cascade,
  content_type text not null check (content_type in ('comment', 'profile')),
  content_id text not null,
  reason text,
  status text not null default 'open' check (status in ('open', 'reviewed', 'dismissed', 'actioned')),
  created_at timestamptz not null default now(),
  unique (reporter_id, content_type, content_id)
);

create table if not exists public.notifications (
  id uuid primary key default gen_random_uuid(),
  recipient_id uuid not null references public.app_users(id) on delete cascade,
  actor_id uuid references public.app_users(id) on delete set null,
  type text not null check (type in ('follow', 'reply', 'comment_like')),
  entity_type text,
  entity_id text,
  metadata jsonb not null default '{}'::jsonb,
  read_at timestamptz,
  created_at timestamptz not null default now()
);

create index if not exists idx_comments_entity on public.comments(entity_type, entity_id, created_at desc);
create index if not exists idx_comment_reactions_comment on public.comment_reactions(comment_id, reaction);
create index if not exists idx_favorites_user on public.favorites(user_id, entity_type);
create index if not exists idx_ratings_entity on public.ratings(entity_type, entity_id);
create index if not exists idx_follows_following on public.follows(following_id);
create index if not exists idx_user_blocks_blocked on public.user_blocks(blocked_id);
create index if not exists idx_content_reports_status on public.content_reports(status, created_at desc);
create index if not exists idx_notifications_recipient_created on public.notifications(recipient_id, created_at desc);
create index if not exists idx_notifications_unread on public.notifications(recipient_id) where read_at is null;

-- The initial hosted schema predated the versioned feature migrations.
alter table public.comments add column if not exists name text,
  add column if not exists image text, add column if not exists artist text;
alter table public.ratings add column if not exists name text,
  add column if not exists image text, add column if not exists artist text;
alter table public.favorites add column if not exists artist text;

create table if not exists public.reviews (
  id uuid primary key default gen_random_uuid(),
  user_id uuid not null references public.app_users(id) on delete cascade,
  entity_type text not null check (entity_type in ('song', 'album', 'artist')),
  entity_id text not null,
  spotify_id text,
  rating_id uuid references public.ratings(id) on delete set null,
  review_text text not null,
  language text,
  helpful_count integer not null default 0,
  not_helpful_count integer not null default 0,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create table if not exists public.music_entities (
  id uuid primary key default gen_random_uuid(),
  entity_type text not null check (entity_type in ('song', 'album', 'artist')),
  spotify_id text not null,
  name text not null,
  image text,
  artist text,
  album text,
  spotify_url text,
  metadata jsonb not null default '{}'::jsonb,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique (entity_type, spotify_id)
);

create table if not exists public.spotify_profiles (
  user_id uuid primary key references public.app_users(id) on delete cascade,
  spotify_user_id text,
  display_name text,
  email text,
  image_url text,
  country text,
  product text,
  spotify_url text
);

create table if not exists public.spotify_sync_snapshots (
  id uuid primary key default gen_random_uuid(),
  user_id uuid not null references public.app_users(id) on delete cascade,
  sync_type text not null,
  status text not null,
  started_at timestamptz not null default now(),
  finished_at timestamptz,
  items_processed integer not null default 0,
  error_message text
);

create table if not exists public.spotify_import_batches (
  id uuid primary key default gen_random_uuid(),
  user_id uuid not null references public.app_users(id) on delete cascade,
  file_name text,
  source_type text,
  status text not null default 'pending',
  total_items integer not null default 0,
  processed_items integer not null default 0,
  error_message text,
  created_at timestamptz not null default now(),
  completed_at timestamptz
);

create table if not exists public.music_signals (
  id uuid primary key default gen_random_uuid(),
  user_id uuid not null references public.app_users(id) on delete cascade,
  source text not null,
  signal_type text not null,
  entity_type text not null,
  entity_id text,
  spotify_id text,
  strength double precision not null default 1,
  occurred_at timestamptz not null default now(),
  metadata jsonb not null default '{}'::jsonb,
  import_batch_id uuid references public.spotify_import_batches(id) on delete set null,
  created_at timestamptz not null default now()
);
