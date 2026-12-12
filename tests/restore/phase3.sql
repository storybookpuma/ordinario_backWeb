begin;
\ir large_profiles.sql
set local role service_role;
set local timezone = 'America/Mexico_City';
do $$
declare
    a uuid := md5('large-a')::uuid;
    b uuid := md5('large-b')::uuid;
    c uuid := md5('large-c')::uuid;
    metrics jsonb;
    progress jsonb;
    f text;
    row_data record;
begin
    foreach f in array array['public.songbox_profile_overlap(uuid,uuid)',
                              'public.songbox_badge_progress(uuid)',
                              'public.top_rated_entities(text,integer)'] loop
        assert not has_function_privilege('anon',f,'execute');
        assert not has_function_privilege('authenticated',f,'execute');
        assert has_function_privilege('service_role',f,'execute');
    end loop;
    progress := public.songbox_badge_progress(a);
    assert progress @> '{"ratingCount":1100,"songs":1000,"albums":100,"night":100,
                         "months":6,"artists":75,"following":1,"favorites":100,"accountDays":370}';
    assert abs((progress->>'average')::numeric - 9100.0 / 1100) < 0.00001;
    assert public.songbox_badge_progress(b) @> '{"night":0,"following":0}';
    metrics := public.songbox_profile_overlap(a,b);
    assert metrics @> '{"sharedCount":10,"totalCompared":2010,"artistOverlap":21,
                        "artistPool":22,"sharedRatingsCount":6,"averageDiff":3}';
    assert jsonb_array_length(metrics->'sharedItems') = 8;
    assert jsonb_array_length(metrics->'topSharedArtists') = 5;
    assert metrics->'topSharedArtists'->0 = '{"name":"Artist 1","count":2}'::jsonb;
    assert jsonb_array_length(metrics->'closestRatings') = 5;
    assert metrics->'closestRatings'->0 @> '{"entityType":"album","entityId":"late-1",
        "name":"Other 1","image":"https://example.invalid/1","diff":0,"yourRating":1,"theirRating":1}';
    assert metrics->'closestRatings'->4->>'diff' = '4';
    assert public.songbox_profile_overlap(a,a) @> '{"sharedCount":1010,"totalCompared":1010,
        "sharedRatingsCount":1100,"averageDiff":0,"artistOverlap":22,"artistPool":22}';
    assert public.songbox_profile_overlap(a,gen_random_uuid()) @> '{"sharedCount":0,"sharedItems":[],
        "topSharedArtists":[],"closestRatings":[],"sharedRatingsCount":0,"averageDiff":null}';

    -- Equal rank and vote count, separate newest non-empty fields and catalog fallback.
    insert into public.music_entities(entity_type,spotify_id,name,image,artist)
    values ('artist','rank-a','Catalog','fixture-cover','Fallback');
    insert into public.ratings(user_id,entity_type,entity_id,rating,name,image,created_at) values
        (a,'artist','rank-a',10,'Old','Old cover','2025-01-01Z'),
        (b,'artist','rank-a',10,'New','','2025-02-01Z'),
        (a,'artist','rank-b',10,'B',null,'2025-01-01Z'),
        (b,'artist','rank-b',10,'B',null,'2025-01-01Z');
    select * into strict row_data from public.top_rated_entities('artist',1);
    assert row_data.entity_id='rank-a' and row_data.rating_count=2 and row_data.average_rating=10;
    assert row_data.name='New' and row_data.image='Old cover' and row_data.artist='Fallback';
    assert (select count(*) from public.top_rated_entities('artist',0))=1;
    assert (select count(*) from public.top_rated_entities('song',999))=100;
    assert (select count(*) from public.top_rated_entities('song',null))=20;

    -- The only match is beyond 1,000, then grows to a full 10,000-vote account.
    insert into public.app_users(id,username,email,password_hash)
    values (c,'large_c','large-c@example.invalid','fixture');
    insert into public.ratings(user_id,entity_type,entity_id,rating)
    select c,'song','independent-'||i,9 from generate_series(1,1000) i;
    insert into public.ratings(user_id,entity_type,entity_id,rating) values (c,'album','late-1',10);
    assert public.songbox_badge_progress(c) @> '{"ratingCount":1001,"albums":1,"songs":1000}';
    assert public.songbox_profile_overlap(c,a) @> '{"sharedRatingsCount":1,"averageDiff":9}';
    insert into public.ratings(user_id,entity_type,entity_id,rating)
    select c,'song','independent-'||i,1 from generate_series(1001,9999) i;
    progress := public.songbox_badge_progress(c);
    assert progress @> '{"ratingCount":10000,"albums":1,"songs":9999}';
    assert (progress->>'average')::numeric = 1.8009;
    update public.ratings set rating=1 where user_id=c and entity_id='late-1';
    assert public.songbox_profile_overlap(c,a) @> '{"sharedRatingsCount":1,"averageDiff":0}';
    assert (public.songbox_badge_progress(c)->>'average')::numeric = 1.8;
    delete from public.ratings where user_id=c and entity_id='late-1';
    assert public.songbox_profile_overlap(c,a) @> '{"sharedRatingsCount":0,"closestRatings":[]}';
    assert public.songbox_badge_progress(c) @> '{"ratingCount":9999,"albums":0}';
end $$;
rollback;
