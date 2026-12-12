create table public.support_requests (
    id uuid primary key,
    created_at timestamptz not null default now(),
    email text not null check (length(email) between 3 and 254),
    topic text not null check (topic in ('account', 'privacy', 'moderation', 'technical', 'other')),
    message text not null check (length(trim(message)) between 1 and 2000)
);
alter table public.support_requests enable row level security;
revoke all on public.support_requests from public, anon, authenticated;
grant select, insert, delete on public.support_requests to service_role;
create index support_requests_created on public.support_requests(created_at);
