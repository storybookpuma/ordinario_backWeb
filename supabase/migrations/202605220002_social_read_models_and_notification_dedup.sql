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

create table if not exists public.user_similarity_edges (
  user_id uuid not null references public.app_users(id) on delete cascade,
  neighbor_id uuid not null references public.app_users(id) on delete cascade,
  score numeric not null default 0,
  shared_favorites_count int not null default 0,
  reason text,
  computed_at timestamptz not null default now(),
  primary key (user_id, neighbor_id),
  check (user_id <> neighbor_id)
);

create table if not exists public.user_notification_counters (
  user_id uuid primary key references public.app_users(id) on delete cascade,
  unread_count int not null default 0,
  updated_at timestamptz not null default now()
);

create index if not exists notifications_dedupe_lookup_idx
  on public.notifications(recipient_id, actor_id, type, entity_type, entity_id, ((metadata->>'commentId')));

create index if not exists idx_user_blocks_blocked on public.user_blocks(blocked_id);
create index if not exists idx_content_reports_status on public.content_reports(status, created_at desc);
create index if not exists idx_notifications_recipient_created on public.notifications(recipient_id, created_at desc);
create index if not exists idx_notifications_actor on public.notifications(actor_id);
create index if not exists idx_notifications_unread on public.notifications(recipient_id) where read_at is null;

create index if not exists idx_notifications_recipient_read_created
  on public.notifications(recipient_id, read_at, created_at desc);

create index if not exists idx_user_similarity_edges_user_score
  on public.user_similarity_edges(user_id, score desc, computed_at desc);
create index if not exists idx_user_similarity_edges_neighbor
  on public.user_similarity_edges(neighbor_id);

drop trigger if exists set_user_notification_counters_updated_at on public.user_notification_counters;
create trigger set_user_notification_counters_updated_at
before update on public.user_notification_counters
for each row execute function public.set_updated_at();
