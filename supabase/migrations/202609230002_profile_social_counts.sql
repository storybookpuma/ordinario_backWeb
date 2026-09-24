-- Read followers/following totals for multiple profiles in one request.
create or replace function public.profile_social_counts(p_user_ids uuid[])
returns table(user_id uuid, follower_count bigint, following_count bigint)
language sql stable
set search_path = ''
as $$
  select ids.user_id,
         (select count(*) from public.follows where following_id = ids.user_id),
         (select count(*) from public.follows where follower_id = ids.user_id)
  from unnest(p_user_ids) as ids(user_id);
$$;

revoke execute on function public.profile_social_counts(uuid[]) from public, anon, authenticated;
grant execute on function public.profile_social_counts(uuid[]) to service_role;
