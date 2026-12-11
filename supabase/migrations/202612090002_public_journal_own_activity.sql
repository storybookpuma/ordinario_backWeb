-- Public launches only expose first-party activity, filtered before keyset paging.
-- Keep the existing RPC intact for older servers and optional local integrations.
create function public.profile_own_music_journal_page(
    p_user_id uuid, p_kind text, p_limit integer, p_before_time timestamptz,
    p_before_id uuid, p_before_kind smallint, p_review_id uuid
)
returns table (
    id uuid, kind text, entity_type text, entity_id text, occurred_at timestamptz,
    name text, image text, artist text, rating integer, review_text text, source text,
    review_title text, event_kind smallint
)
language sql stable security invoker set search_path = ''
as $$
    with events as (
        (
            select c.id, 'review'::text, c.entity_type, c.entity_id, c.created_at, c.name, c.image, c.artist,
                   null::integer, c.comment_text, null::text, c.review_title, 3::smallint
            from public.comments c
            where c.user_id = p_user_id and c.parent_id is null and c.entity_type in ('song', 'album', 'artist')
              and p_kind in ('all', 'review') and (p_review_id is null or c.id = p_review_id)
              and (p_before_time is null or (
                  c.created_at <= p_before_time and (c.created_at, c.id, 3::smallint) <
                  (p_before_time, p_before_id, p_before_kind)
              ))
            order by c.created_at desc, c.id desc
            limit greatest(1, least(p_limit, 51))
        )
        union all
        (
            select r.id, 'rating'::text, r.entity_type, r.entity_id, r.created_at, r.name, r.image, r.artist,
                   r.rating, null::text, null::text, null::text, 2::smallint
            from public.ratings r
            where r.user_id = p_user_id and p_kind in ('all', 'rating') and p_review_id is null
              and (p_before_time is null or (
                  r.created_at <= p_before_time and (r.created_at, r.id, 2::smallint) <
                  (p_before_time, p_before_id, p_before_kind)
              ))
            order by r.created_at desc, r.id desc
            limit greatest(1, least(p_limit, 51))
        )
        union all
        (
            select s.id, 'play'::text, s.entity_type, nullif(s.entity_id, ''), s.occurred_at,
                   s.metadata->>'name', s.metadata->>'image', s.metadata->>'artist',
                   null::integer, null::text, s.source, null::text, 1::smallint
            from public.music_signals s
            where s.user_id = p_user_id and p_kind in ('all', 'play') and p_review_id is null
              and s.entity_type = 'song' and s.source = 'songbox' and s.signal_type in ('recent_play', 'manual_play')
              and nullif(s.entity_id, '') is not null
              and (p_before_time is null or (
                  s.occurred_at <= p_before_time and (s.occurred_at, s.id, 1::smallint) <
                  (p_before_time, p_before_id, p_before_kind)
              ))
            order by s.occurred_at desc, s.id desc
            limit greatest(1, least(p_limit, 51))
        )
    ),
    page as (
        select *
        from events as e(id, kind, entity_type, entity_id, occurred_at, name, image, artist, rating, review_text, source, review_title, event_kind)
        order by e.occurred_at desc, e.id desc, e.event_kind desc
        limit greatest(1, least(p_limit, 51))
    )
    select p.id, p.kind, p.entity_type, p.entity_id, p.occurred_at,
           coalesce(nullif(p.name, ''), m.name),
           coalesce(nullif(p.image, ''), m.image),
           coalesce(nullif(p.artist, ''), m.artist),
           coalesce(p.rating, r.rating), p.review_text, p.source, p.review_title, p.event_kind
    from page p
    left join public.music_entities m on m.entity_type = p.entity_type and m.spotify_id = p.entity_id
    left join public.ratings r on p.kind = 'review' and r.user_id = p_user_id
        and r.entity_type = p.entity_type and r.entity_id = p.entity_id
    order by p.occurred_at desc, p.id desc, p.event_kind desc;
$$;

revoke all on function public.profile_own_music_journal_page(uuid, text, integer, timestamptz, uuid, smallint, uuid) from public, anon, authenticated;
grant execute on function public.profile_own_music_journal_page(uuid, text, integer, timestamptz, uuid, smallint, uuid) to service_role;
