-- Synthetic data for both the transactional SQL contract and the isolated HTTP probe.
do $$
declare
    a uuid := md5('large-a')::uuid;
    b uuid := md5('large-b')::uuid;
begin
    if current_database() <> 'songbox_rehearsal'
       or current_setting('songbox.restore_drill', true) is distinct from 'on' then
        raise exception 'This fixture requires an isolated restore';
    end if;
    insert into public.app_users(id,username,email,password_hash,created_at) values
        (a,'large_a','large-a@example.invalid','fixture',now() - interval '370 days'),
        (b,'large_b','large-b@example.invalid','fixture',now());

    -- The first thousand votes are exclusive to each user, all high and in one month.
    insert into public.ratings(user_id,entity_type,entity_id,rating,created_at)
    select person, 'song', person::text || '-' || i, 9, '2025-01-02 12:00Z'
    from unnest(array[a,b]) person cross join generate_series(1,1000) i;
    insert into public.ratings(user_id,entity_type,entity_id,rating,artist,created_at)
    select a, 'album', 'late-' || i, 1, ' Artist ' || i || ', , Artist ' || i,
           '2025-02-01 04:59Z'::timestamptz + (i % 5) * interval '1 month'
    from generate_series(1,100) i;
    insert into public.ratings(user_id,entity_type,entity_id,rating,name,artist,image,created_at)
    select b, 'album', 'late-' || i, 1 + (array[0,1,2,3,4,8])[i], 'Other ' || i, 'Other artist',
           'https://example.invalid/' || i, '2025-07-01 05:00Z'
    from generate_series(1,6) i;
    -- Same id, different type: never a match.
    insert into public.ratings(user_id,entity_type,entity_id,rating,created_at)
    values (b,'song','late-7',1,'2025-07-01 05:00Z');

    insert into public.favorites(user_id,entity_type,entity_id,created_at,name,image)
    select person, 'album', person::text || '-' || i, '2026-01-01 12:00Z',
           'Fixture '||i, 'https://example.invalid/album/'||i
    from unnest(array[a,b]) person cross join generate_series(1,1000) i;
    -- All shared rows lie outside the old descending PostgREST window.
    insert into public.favorites(user_id,entity_type,entity_id,name,artist,created_at)
    select person, 'artist', 'common-' || i, 'Artist ' || i,
           case when i = 1 then case when person = a then E'\tMix , Mix,, ' else 'Mix' end end,
           '2025-01-01 12:00Z'
    from unnest(array[a,b]) person cross join generate_series(1,10) i;
    insert into public.follows(follower_id,following_id) values(a,b);
end $$;
