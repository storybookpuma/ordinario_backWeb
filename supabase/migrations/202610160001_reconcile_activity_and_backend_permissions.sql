-- Backend-only access: Flask authenticates users, service_role calls PostgREST.
do $$
declare t record;
begin
  for t in select tablename from pg_tables where schemaname = 'public' loop
    execute format('revoke all on table public.%I from anon, authenticated', t.tablename);
    execute format('alter table public.%I enable row level security', t.tablename);
  end loop;
end $$;
grant select, insert, update, delete on public.subscription_events to service_role;

-- Exact duplicates of existing PK/unique indexes, not constraint-owned indexes.
drop index if exists public.idx_follows_follower_following;
drop index if exists public.idx_favorites_user_entity;

drop function if exists public.activity_feed(uuid[], int, timestamptz);
create function public.activity_feed(p_user_ids uuid[] default null, p_limit int default 20, p_before timestamptz default null)
returns table(type text, entity_type text, entity_id text, user_id uuid, comment_id uuid,
  username text, user_photo text, text text, rating int, name text, image text, artist text, occurred_at timestamptz)
language sql stable set search_path = '' as $$
  select * from (
    select 'comment'::text, c.entity_type, c.entity_id, c.user_id, c.id,
      coalesce(u.username, 'Usuario'), u.profile_picture, c.comment_text, null::int, c.name, c.image, c.artist, c.created_at
    from public.comments c left join public.app_users u on u.id = c.user_id
    where (p_user_ids is null or c.user_id = any(p_user_ids)) and c.parent_id is null
      and (p_before is null or c.created_at < p_before)
    union all
    select 'rating'::text, r.entity_type, r.entity_id, r.user_id, null::uuid,
      coalesce(u.username, 'Usuario'), u.profile_picture, null::text, r.rating, r.name, r.image, r.artist, r.created_at
    from public.ratings r left join public.app_users u on u.id = r.user_id
    where (p_user_ids is null or r.user_id = any(p_user_ids)) and (p_before is null or r.created_at < p_before)
    union all
    select 'favorite'::text, f.entity_type, f.entity_id, f.user_id, null::uuid,
      coalesce(u.username, 'Usuario'), u.profile_picture, null::text, null::int, f.name, f.image, f.artist, f.created_at
    from public.favorites f left join public.app_users u on u.id = f.user_id
    where (p_user_ids is null or f.user_id = any(p_user_ids)) and (p_before is null or f.created_at < p_before)
  ) activities order by 13 desc limit least(greatest(p_limit, 1), 100);
$$;
revoke execute on function public.activity_feed(uuid[], int, timestamptz) from public, anon, authenticated;
grant execute on function public.activity_feed(uuid[], int, timestamptz) to service_role;
