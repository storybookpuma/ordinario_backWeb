-- Exercise the historical upgrade path before catalog_item_id exists.
do $$
declare
    people uuid[] := array[gen_random_uuid(), gen_random_uuid()];
    author uuid;
    peer uuid;
    kind text;
    ref text;
    title text;
    cover text;
    vote uuid;
    review uuid;
begin
    if current_database() <> 'songbox_rehearsal'
       or current_setting('songbox.restore_drill', true) is distinct from 'on' then
        raise exception 'Run with python -m scripts.rehearse_restore';
    end if;
    insert into public.app_users(id, username, email, password_hash) values
        (people[1], 'fixture_mx', 'mx@example.invalid', 'synthetic-only'),
        (people[2], 'fixture_es', 'es@example.invalid', 'synthetic-only');
    insert into public.follows(follower_id, following_id) values (people[1], people[2]);

    for i in 1..32 loop
        author := people[1 + (i - 1) % 2];
        peer := people[1 + i % 2];
        kind := (array['song', 'album', 'artist'])[1 + (i - 1) % 3];
        ref := 'fixture-' || i;
        title := 'Música ' || ref;
        cover := 'https://example.invalid/' || ref || '.jpg';
        -- One item has only the display fields on a historical rating.
        if i < 32 then
            insert into public.music_entities(entity_type, spotify_id, name, image, artist)
                values (kind, ref, title, cover, 'Artista de prueba');
        end if;
        insert into public.favorites(user_id, entity_type, entity_id) values (author, kind, ref);
        insert into public.ratings(user_id, entity_type, entity_id, rating, name, image)
            values (author, kind, ref, 1 + i % 10, case when i = 32 then title end,
                    case when i = 32 then cover end) returning id into vote;
        insert into public.music_signals(user_id, source, signal_type, entity_type, entity_id)
            values (author, 'songbox', 'rating', kind, ref);
        if i <= 2 then
            insert into public.reviews(user_id, entity_type, entity_id, rating_id, review_text)
                values (author, kind, ref, vote, 'Reseña ' || ref);
            insert into public.comments(user_id, entity_type, entity_id, comment_text, review_title)
                values (author, kind, ref, 'Comentario ' || ref, 'Título ' || ref) returning id into review;
            insert into public.comments(user_id, entity_type, entity_id, comment_text, parent_id)
                values (peer, kind, ref, 'Respuesta ' || ref, review);
            insert into public.comment_reactions(comment_id, user_id, reaction)
                values (review, peer, 'like');
        end if;
    end loop;
end $$;
