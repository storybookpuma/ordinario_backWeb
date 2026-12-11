-- Keep only the object references needed to retry external cleanup after commit.
create table public.account_deletion_cleanup (
    user_id uuid primary key,
    avatar text,
    created_at timestamptz not null default now()
);
alter table public.account_deletion_cleanup enable row level security;
revoke all on public.account_deletion_cleanup from public, anon, authenticated;
grant select, insert, delete on public.account_deletion_cleanup to service_role;

create function public.delete_songbox_account(p_user_id uuid, p_password_hash text)
returns boolean language plpgsql security invoker set search_path = '' as $$
declare
    picture text;
begin
    select profile_picture into picture from public.app_users
    where id = p_user_id and password_hash = p_password_hash for update;
    if not found then return false; end if;
    insert into public.account_deletion_cleanup(user_id, avatar) values (p_user_id, picture);
    delete from public.notifications where actor_id = p_user_id;
    delete from public.comments where entity_type = 'profile' and entity_id = p_user_id::text;
    delete from public.app_users where id = p_user_id;
    return true;
end;
$$;
revoke all on function public.delete_songbox_account(uuid,text) from public, anon, authenticated;
grant execute on function public.delete_songbox_account(uuid,text) to service_role;
