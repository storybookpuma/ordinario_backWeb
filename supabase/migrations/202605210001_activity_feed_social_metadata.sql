drop function if exists public.activity_feed(uuid[], int, timestamptz);

create or replace function public.activity_feed(
  p_user_ids uuid[] default null,
  p_limit int default 20,
  p_before timestamptz default null
)
returns table (
  type text,
  entity_type text,
  entity_id text,
  user_id uuid,
  comment_id uuid,
  username text,
  user_photo text,
  text text,
  rating int,
  name text,
  image text,
  artist text,
  occurred_at timestamptz
)
language sql
stable
set search_path = ''
as $$
  select *
  from (
    select
      'comment'::text as type,
      c.entity_type,
      c.entity_id,
      c.user_id,
      c.id as comment_id,
      coalesce(u.username, 'Usuario') as username,
      u.profile_picture as user_photo,
      c.comment_text as text,
      null::int as rating,
      c.name,
      c.image,
      c.artist,
      c.created_at as occurred_at
    from public.comments c
    left join public.app_users u on u.id = c.user_id
    where (p_user_ids is null or c.user_id = any(p_user_ids))
      and c.parent_id is null
      and (p_before is null or c.created_at < p_before)

    union all

    select
      'rating'::text as type,
      r.entity_type,
      r.entity_id,
      r.user_id,
      null::uuid as comment_id,
      coalesce(u.username, 'Usuario') as username,
      u.profile_picture as user_photo,
      null::text as text,
      r.rating,
      r.name,
      r.image,
      r.artist,
      r.created_at as occurred_at
    from public.ratings r
    left join public.app_users u on u.id = r.user_id
    where (p_user_ids is null or r.user_id = any(p_user_ids))
      and (p_before is null or r.created_at < p_before)

    union all

    select
      'favorite'::text as type,
      f.entity_type,
      f.entity_id,
      f.user_id,
      null::uuid as comment_id,
      coalesce(u.username, 'Usuario') as username,
      u.profile_picture as user_photo,
      null::text as text,
      null::int as rating,
      f.name,
      f.image,
      f.artist,
      f.created_at as occurred_at
    from public.favorites f
    left join public.app_users u on u.id = f.user_id
    where (p_user_ids is null or f.user_id = any(p_user_ids))
      and (p_before is null or f.created_at < p_before)
  ) activities
  order by occurred_at desc
  limit least(greatest(p_limit, 1), 100);
$$;

revoke execute on function public.activity_feed(uuid[], int, timestamptz) from public;
revoke execute on function public.activity_feed(uuid[], int, timestamptz) from anon;
revoke execute on function public.activity_feed(uuid[], int, timestamptz) from authenticated;
grant execute on function public.activity_feed(uuid[], int, timestamptz) to service_role;
