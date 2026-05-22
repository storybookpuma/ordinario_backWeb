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

create index if not exists idx_user_blocks_blocked on public.user_blocks(blocked_id);
create index if not exists idx_content_reports_status on public.content_reports(status, created_at desc);
