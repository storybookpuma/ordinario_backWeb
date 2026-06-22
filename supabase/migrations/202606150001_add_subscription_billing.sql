alter table public.app_users
  add column if not exists plus_started_at timestamptz,
  add column if not exists plus_source text check (plus_source in ('manual', 'app_store', 'play_store', 'revenuecat'));

create table if not exists public.subscription_events (
  id uuid primary key default gen_random_uuid(),
  user_id uuid not null references public.app_users(id) on delete cascade,
  store text not null default 'unknown',
  event_type text not null,
  product_id text,
  transaction_id text,
  original_transaction_id text,
  revenuecat_event_id text unique,
  payload jsonb not null default '{}'::jsonb,
  occurred_at timestamptz not null,
  created_at timestamptz not null default now()
);

create index if not exists idx_subscription_events_user_occurred_at
  on public.subscription_events(user_id, occurred_at desc);

create index if not exists idx_subscription_events_original_transaction_id
  on public.subscription_events(original_transaction_id);
