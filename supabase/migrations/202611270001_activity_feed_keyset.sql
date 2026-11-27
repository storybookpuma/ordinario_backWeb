-- The original activity_feed stays available to older workers and Home.
-- Sort within each source, then merge at most three bounded pages.
create index if not exists idx_activity_comments_root_time_id
  on public.comments (created_at desc, id desc) where parent_id is null;
create index if not exists idx_activity_ratings_time_id
  on public.ratings (created_at desc, id desc);
create index if not exists idx_activity_favorites_time_id
  on public.favorites (created_at desc, id desc);

create function public.activity_feed_page(
  p_user_ids uuid[], p_excluded_user_ids uuid[], p_limit int,
  p_before timestamptz, p_before_kind smallint, p_before_id uuid
)
returns table (
  type text, entity_type text, entity_id text, user_id uuid, comment_id uuid,
  username text, user_photo text, text text, rating int, name text, image text,
  artist text, occurred_at timestamptz, event_kind smallint, event_id uuid
)
language sql stable set search_path = '' as $$
  with candidates as (
    (
      select 'comment'::text, c.entity_type, c.entity_id, c.user_id, c.id,
        c.comment_text, null::int, c.name, c.image, c.artist, c.created_at, 3::smallint, c.id
      from public.comments c
      where c.parent_id is null
        and (p_user_ids is null or c.user_id = any(p_user_ids))
        and (p_excluded_user_ids is null or c.user_id <> all(p_excluded_user_ids))
        and (p_before is null or (
          c.created_at <= p_before
          and (c.created_at < p_before or (3::smallint, c.id) < (p_before_kind, p_before_id))
        ))
      order by c.created_at desc, c.id desc limit least(greatest(p_limit, 1), 100)
    )
    union all
    (
      select 'rating'::text, r.entity_type, r.entity_id, r.user_id, null::uuid,
        null::text, r.rating, r.name, r.image, r.artist, r.created_at, 2::smallint, r.id
      from public.ratings r
      where (p_user_ids is null or r.user_id = any(p_user_ids))
        and (p_excluded_user_ids is null or r.user_id <> all(p_excluded_user_ids))
        and (p_before is null or (
          r.created_at <= p_before
          and (r.created_at < p_before or (2::smallint, r.id) < (p_before_kind, p_before_id))
        ))
      order by r.created_at desc, r.id desc limit least(greatest(p_limit, 1), 100)
    )
    union all
    (
      select 'favorite'::text, f.entity_type, f.entity_id, f.user_id, null::uuid,
        null::text, null::int, f.name, f.image, f.artist, f.created_at, 1::smallint, f.id
      from public.favorites f
      where (p_user_ids is null or f.user_id = any(p_user_ids))
        and (p_excluded_user_ids is null or f.user_id <> all(p_excluded_user_ids))
        and (p_before is null or (
          f.created_at <= p_before
          and (f.created_at < p_before or (1::smallint, f.id) < (p_before_kind, p_before_id))
        ))
      order by f.created_at desc, f.id desc limit least(greatest(p_limit, 1), 100)
    )
  ), page as (
    select * from candidates
      as a(type, entity_type, entity_id, user_id, comment_id, body, rating, name, image, artist, occurred_at, event_kind, event_id)
      order by a.occurred_at desc, a.event_kind desc, a.event_id desc
      limit least(greatest(p_limit, 1), 100)
  )
  select a.type, a.entity_type, a.entity_id, a.user_id, a.comment_id,
    coalesce(u.username, 'Usuario'), u.profile_picture, a.body, a.rating, a.name, a.image,
    a.artist, a.occurred_at, a.event_kind, a.event_id
  from page a left join public.app_users u on u.id = a.user_id
  order by a.occurred_at desc, a.event_kind desc, a.event_id desc;
$$;
revoke execute on function public.activity_feed_page(uuid[], uuid[], int, timestamptz, smallint, uuid) from public, anon, authenticated;
grant execute on function public.activity_feed_page(uuid[], uuid[], int, timestamptz, smallint, uuid) to service_role;
