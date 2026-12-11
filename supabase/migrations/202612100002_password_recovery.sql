alter table public.app_users add column password_changed_at timestamptz;

create table public.password_reset_links (
    user_id uuid primary key references public.app_users(id) on delete cascade,
    digest text not null unique,
    expires_at timestamptz not null default (now() + interval '30 minutes')
);
alter table public.password_reset_links enable row level security;
revoke all on public.password_reset_links from public, anon, authenticated;
grant select, insert, update, delete on public.password_reset_links to service_role;

create function public.consume_password_reset(p_digest text, p_hash text)
returns table(user_id uuid, email text)
language sql security invoker set search_path = '' as $$
    with consumed as (
        delete from public.password_reset_links
        where digest = p_digest and expires_at > clock_timestamp()
        returning user_id
    )
    update public.app_users u set password_hash = p_hash, password_changed_at = clock_timestamp()
    from consumed c where u.id = c.user_id returning u.id, u.email;
$$;
revoke all on function public.consume_password_reset(text,text) from public, anon, authenticated;
grant execute on function public.consume_password_reset(text,text) to service_role;
