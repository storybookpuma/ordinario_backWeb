create table if not exists public.profile_featured_reviews (
    user_id uuid primary key references public.app_users(id) on delete cascade,
    comment_id uuid not null references public.comments(id) on delete cascade
);

alter table public.profile_featured_reviews enable row level security;
revoke all on public.profile_featured_reviews from public, anon, authenticated;
grant select, insert, update, delete on public.profile_featured_reviews to service_role;
create index if not exists idx_profile_featured_reviews_comment on public.profile_featured_reviews(comment_id);

create index if not exists idx_profile_journal_reviews
    on public.comments(user_id, created_at desc, id desc)
    where parent_id is null and entity_type in ('song', 'album', 'artist');
create index if not exists idx_profile_journal_ratings
    on public.ratings(user_id, created_at desc, id desc);
create index if not exists idx_profile_journal_plays
    on public.music_signals(user_id, occurred_at desc, id desc)
    where entity_type = 'song' and signal_type in ('recent_play', 'imported_play');

create or replace function public.profile_music_journal(
    p_user_id uuid, p_kind text, p_limit integer, p_before_time timestamptz,
    p_before_id uuid, p_review_id uuid
)
returns table (
    id uuid, kind text, entity_type text, entity_id text, occurred_at timestamptz,
    name text, image text, artist text, rating integer, review_text text, source text
)
language sql stable security invoker set search_path = ''
as $$
    with events as (
        select c.id, 'review'::text as kind, c.entity_type, c.entity_id,
               c.created_at as occurred_at, c.name, c.image, c.artist,
               null::integer as rating, c.comment_text as review_text, null::text as source
        from public.comments c
        where c.user_id = p_user_id and c.parent_id is null
          and c.entity_type in ('song', 'album', 'artist')
          and p_kind in ('all', 'review') and (p_review_id is null or c.id = p_review_id)
        union all
        select r.id, 'rating', r.entity_type, r.entity_id, r.created_at,
               r.name, r.image, r.artist, r.rating, null, null
        from public.ratings r
        where r.user_id = p_user_id and p_kind in ('all', 'rating') and p_review_id is null
        union all
        select s.id, 'play', s.entity_type, coalesce(nullif(s.entity_id, ''), nullif(s.spotify_id, '')),
               s.occurred_at, s.metadata->>'name', s.metadata->>'image', s.metadata->>'artist',
               null, null, s.source
        from public.music_signals s
        where s.user_id = p_user_id and p_kind in ('all', 'play') and p_review_id is null
          and s.entity_type = 'song' and s.signal_type in ('recent_play', 'imported_play')
          and coalesce(nullif(s.entity_id, ''), nullif(s.spotify_id, '')) is not null
    ),
    page as (
        select e.*
        from events e
        where p_before_time is null or (e.occurred_at, e.id) < (p_before_time, p_before_id)
        order by e.occurred_at desc, e.id desc
        limit greatest(1, least(p_limit, 51))
    )
    select p.id, p.kind, p.entity_type, p.entity_id, p.occurred_at,
           coalesce(nullif(p.name, ''), m.name),
           coalesce(nullif(p.image, ''), m.image),
           coalesce(nullif(p.artist, ''), m.artist),
           coalesce(p.rating, r.rating), p.review_text, p.source
    from page p
    left join public.music_entities m on m.entity_type = p.entity_type and m.spotify_id = p.entity_id
    left join public.ratings r on p.kind = 'review' and r.user_id = p_user_id
        and r.entity_type = p.entity_type and r.entity_id = p.entity_id
    order by p.occurred_at desc, p.id desc;
$$;

create or replace function public.set_profile_featured_review(p_user_id uuid, p_comment_id uuid)
returns boolean
language sql volatile security invoker set search_path = ''
as $$
    with saved as (
        insert into public.profile_featured_reviews(user_id, comment_id)
        select c.user_id, c.id
        from public.comments c
        where c.id = p_comment_id and c.user_id = p_user_id and c.parent_id is null
          and c.entity_type in ('song', 'album', 'artist')
        on conflict (user_id) do update set comment_id = excluded.comment_id
        returning 1
    )
    select exists(select 1 from saved);
$$;

revoke all on function public.profile_music_journal(uuid, text, integer, timestamptz, uuid, uuid) from public, anon, authenticated;
grant execute on function public.profile_music_journal(uuid, text, integer, timestamptz, uuid, uuid) to service_role;
revoke all on function public.set_profile_featured_review(uuid, uuid) from public, anon, authenticated;
grant execute on function public.set_profile_featured_review(uuid, uuid) to service_role;
