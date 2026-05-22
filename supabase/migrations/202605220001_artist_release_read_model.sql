create table if not exists public.artist_releases (
  artist_id text not null,
  album_id text not null,
  release_group text not null check (release_group in ('album', 'single', 'appears_on', 'compilation')),
  name text,
  image text,
  artist text,
  release_date text,
  release_year int,
  total_tracks int,
  spotify_url text,
  metadata jsonb not null default '{}'::jsonb,
  last_refreshed_at timestamptz,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  primary key (artist_id, album_id)
);

create table if not exists public.artist_release_refreshes (
  artist_id text primary key,
  status text not null default 'idle' check (status in ('idle', 'running', 'completed', 'failed')),
  last_started_at timestamptz,
  last_completed_at timestamptz,
  error text,
  album_count int not null default 0,
  single_count int not null default 0,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create or replace function public.set_updated_at()
returns trigger
language plpgsql
set search_path = ''
as $$
begin
  new.updated_at = now();
  return new;
end;
$$;

drop trigger if exists set_artist_releases_updated_at on public.artist_releases;
create trigger set_artist_releases_updated_at
before update on public.artist_releases
for each row execute function public.set_updated_at();

drop trigger if exists set_artist_release_refreshes_updated_at on public.artist_release_refreshes;
create trigger set_artist_release_refreshes_updated_at
before update on public.artist_release_refreshes
for each row execute function public.set_updated_at();

create index if not exists idx_artist_releases_artist_group_date
  on public.artist_releases(artist_id, release_group, release_date desc);

create index if not exists idx_artist_releases_artist_updated
  on public.artist_releases(artist_id, updated_at desc);

create index if not exists idx_artist_releases_album
  on public.artist_releases(album_id);

create index if not exists idx_artist_release_refreshes_status
  on public.artist_release_refreshes(status, updated_at desc);
