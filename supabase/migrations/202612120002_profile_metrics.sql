-- Profile totals are independent of PostgREST's response row limit.
-- The public preview only needs the newest 24 rows, regardless of entity type.
create index if not exists idx_favorites_user_recent
    on public.favorites (user_id, created_at desc, id desc);

-- Only the service role may call these. The API checks blocks before comparing.
create or replace function public.songbox_profile_overlap(p_viewer uuid, p_target uuid)
returns jsonb language sql stable security invoker set search_path = '' as $$
    with shared as materialized (
        select a.entity_type, a.entity_id
        from public.favorites a
        join public.favorites b using (entity_type, entity_id)
        where a.user_id = p_viewer and b.user_id = p_target and a.entity_id <> ''
    ), examples as (
        select entity_type, entity_id from shared order by entity_type, entity_id limit 8
    ), artists as (
        -- Artist favorites contribute twice, plus one for each listed credit.
        -- Keep repeated credits and original case, including on artist favorites.
        select f.user_id, credit.name, sum(credit.weight) as weight
        from public.favorites f
        cross join lateral (
            select f.name, 2 where f.entity_type = 'artist' and f.name <> ''
            union all
            select regexp_replace(part, '^[[:space:]]+|[[:space:]]+$', '', 'g'), 1
            from unnest(string_to_array(f.artist, ',')) part
        ) credit(name, weight)
        where f.user_id in (p_viewer, p_target) and credit.name <> ''
        group by f.user_id, credit.name
    ), weights as (
        select name,
            coalesce(max(weight) filter (where user_id = p_viewer), 0) as mine,
            coalesce(max(weight) filter (where user_id = p_target), 0) as theirs
        from artists group by name
    ), common_artists as (
        select name, least(mine, theirs) as n from weights
        where mine > 0 and theirs > 0 order by n desc, name collate "C" limit 5
    ), matches as materialized (
        select a.entity_type, a.entity_id, abs(a.rating - b.rating) as diff
        from public.ratings a join public.ratings b using (entity_type, entity_id)
        where a.user_id = p_viewer and b.user_id = p_target and a.entity_id <> ''
    ), closest as (
        select * from matches order by diff, entity_type, entity_id limit 5
    )
    select jsonb_build_object(
        'sharedCount', (select count(*) from shared),
        'totalCompared', (select count(*) from public.favorites where user_id = p_viewer and entity_id <> '')
                       + (select count(*) from public.favorites where user_id = p_target and entity_id <> '')
                       - (select count(*) from shared),
        'sharedItems', coalesce((
            select jsonb_agg(jsonb_build_object(
                'entityType', b.entity_type, 'entityId', b.entity_id, 'name', b.name,
                'image', b.image, 'artist', b.artist
            ) order by b.entity_type, b.entity_id)
            from examples e join public.favorites b using (entity_type, entity_id)
            where b.user_id = p_target
        ), '[]'::jsonb),
        'artistOverlap', (select coalesce(sum(least(mine, theirs)), 0) from weights),
        'artistPool', (select coalesce(sum(greatest(mine, theirs)), 0) from weights),
        'topSharedArtists', coalesce((
            select jsonb_agg(jsonb_build_object('name', name, 'count', n)
                             order by n desc, name collate "C") from common_artists
        ), '[]'::jsonb),
        'sharedRatingsCount', (select count(*) from matches),
        'averageDiff', (select avg(diff)::double precision from matches),
        'closestRatings', coalesce((
            select jsonb_agg(jsonb_build_object(
                'entityType', c.entity_type, 'entityId', c.entity_id,
                'name', coalesce(nullif(a.name, ''), b.name),
                'image', coalesce(nullif(a.image, ''), b.image),
                'artist', coalesce(nullif(a.artist, ''), b.artist),
                'yourRating', a.rating, 'theirRating', b.rating, 'diff', c.diff
            ) order by c.diff, c.entity_type, c.entity_id)
            from closest c join public.ratings a using (entity_type, entity_id)
                           join public.ratings b using (entity_type, entity_id)
            where a.user_id = p_viewer and b.user_id = p_target
        ), '[]'::jsonb)
    );
$$;

create or replace function public.songbox_badge_progress(p_user_id uuid)
returns jsonb language sql stable security invoker set search_path = '' as $$
    -- Averages and time buckets need the entire history. For threshold-only
    -- fields stop at the highest award supported by the API.
    select jsonb_build_object(
        'ratingCount', count(*),
        'average', coalesce(avg(r.rating)::double precision, 0),
        'albums', count(*) filter (where r.entity_type = 'album'),
        'songs', count(*) filter (where r.entity_type = 'song'),
        'night', count(*) filter (where extract(hour from r.created_at at time zone 'UTC') < 5),
        'months', count(distinct date_trunc('month', r.created_at at time zone 'UTC')),
        'artists', (select count(*) from (
            select distinct regexp_replace(part, '^[[:space:]]+|[[:space:]]+$', '', 'g') as name
            from public.ratings t cross join lateral unnest(string_to_array(t.artist, ',')) part
            where t.user_id = p_user_id and part ~ '[^[:space:]]'
            limit 75
        ) artist_progress),
        'favorites', (select count(*) from (
            select 1 from public.favorites where user_id = p_user_id limit 100
        ) favorite_progress),
        'following', (select count(*) from (
            select 1 from public.follows where follower_id = p_user_id limit 25
        ) following_progress),
        'accountDays', (select floor(extract(epoch from (now() - u.created_at)) / 86400)
                        from public.app_users u where u.id = p_user_id)
    )
    from public.ratings r where r.user_id = p_user_id;
$$;

revoke all on function public.songbox_profile_overlap(uuid, uuid) from public, anon, authenticated;
revoke all on function public.songbox_badge_progress(uuid) from public, anon, authenticated;
grant execute on function public.songbox_profile_overlap(uuid, uuid) to service_role;
grant execute on function public.songbox_badge_progress(uuid) to service_role;
