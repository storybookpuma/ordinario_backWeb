-- This fixture belongs only to a fresh rehearsal cluster.
do $$
begin
    if current_database() <> 'songbox_rehearsal'
       or current_setting('songbox.restore_drill', true) is distinct from 'on' then
        raise exception 'Run with python -m scripts.loadtest';
    end if;
    create role authenticator login noinherit;
    grant anon, authenticated, service_role to authenticator;
    insert into public.app_users(id,username,email,password_hash,community_rules_version,community_rules_accepted_at)
    select md5('bench-'||i)::uuid, 'bench_'||i, 'bench-'||i||'@example.invalid',
           'invalid', current_setting('songbox.rules_version'), now()
    from generate_series(1,100) i;
    insert into public.music_entities(entity_type,spotify_id,name,image,artist)
    select kind, kind||'-'||i, 'Prueba '||kind||' '||i, 'https://example.invalid/cover/'||i, 'Artista '||i
    from unnest(array['song','album','artist']) kind
    cross join lateral generate_series(1,case when kind='song' then 600 else 40 end) i;
    insert into public.ratings(user_id,entity_type,entity_id,rating)
    select md5('bench-'||u)::uuid, 'song', 'song-'||i, 1+(i+u)%10
    from generate_series(1,100) u cross join generate_series(1,600) i
    where (u+i)%5=0;
    insert into public.music_signals(user_id,source,signal_type,entity_type,entity_id)
    select user_id,'songbox','rating',entity_type,entity_id from public.ratings where entity_id like 'song-%';
end $$;
analyze;
