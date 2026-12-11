alter table public.app_users
    add column community_rules_version text,
    add column community_rules_accepted_at timestamptz,
    add constraint community_rules_acceptance_complete check (
        (community_rules_version is null) = (community_rules_accepted_at is null)
    );

create function public.accept_community_rules(p_user_id uuid, p_version text)
returns boolean language plpgsql set search_path = '' as $$
begin
    update public.app_users
    set community_rules_version = p_version, community_rules_accepted_at = now()
    where id = p_user_id and community_rules_version is distinct from p_version;
    return exists (
        select 1 from public.app_users where id = p_user_id and community_rules_version = p_version
    );
end;
$$;

revoke execute on function public.accept_community_rules(uuid, text) from public, anon, authenticated;
grant execute on function public.accept_community_rules(uuid, text) to service_role;
