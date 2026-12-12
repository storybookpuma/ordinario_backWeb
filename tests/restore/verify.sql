-- Assertions are enabled by the rehearsal runner. All trial writes roll back.
begin;
do $$
declare
    table_access text := 'SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER';
begin
    if current_database() <> 'songbox_rehearsal'
       or current_setting('songbox.restore_drill', true) is distinct from 'on' then
        raise exception 'Run with python -m scripts.rehearse_restore';
    end if;
    assert exists(select from storage.buckets where id='spotify-imports' and public is false);
    assert not exists(
        select from pg_tables where schemaname='public' and (
            not rowsecurity or has_table_privilege('anon', format('public.%I', tablename), table_access)
            or has_table_privilege('authenticated', format('public.%I', tablename), table_access)
        )
    ), 'A private table lacks RLS or grants client access';
end $$;

set local role service_role;
do $$
declare
    person uuid;
    first_person uuid;
    second_person uuid;
begin
    select id into strict first_person from public.app_users where username='fixture_mx';
    select id into strict second_person from public.app_users where username='fixture_es';
    assert (select count(*) from public.app_users) = 2;
    assert (select count(*) from public.catalog_items) = 32;
    assert (select count(*) from public.catalog_provider_refs) = 32;
    assert (select count(*) from public.catalog_display where name = 'Música ' || external_id
        and image = 'https://example.invalid/' || external_id || '.jpg') = 32;
    assert (select count(*) from unnest(array['song', 'album', 'artist']) as types(kind)
        cross join lateral public.top_rated_entities(kind, 32) as item
        where item.name = 'Música ' || item.entity_id
        and item.image = 'https://example.invalid/' || item.entity_id || '.jpg') = 32;

    foreach person in array array[first_person, second_person] loop
        assert (select count(*) from public.favorites f
            join public.ratings r using (user_id, entity_type, entity_id, catalog_item_id)
            join public.music_signals s using (user_id, entity_type, entity_id, catalog_item_id)
            join public.catalog_display d on d.catalog_item_id=f.catalog_item_id
            where f.user_id=person and d.external_id=f.entity_id and s.source='songbox') = 16;
        assert (select count(*) from public.comments c
            join public.reviews v using (user_id, entity_type, entity_id, catalog_item_id)
            join public.ratings r on r.id=v.rating_id and r.catalog_item_id=v.catalog_item_id
            join public.comments reply on reply.parent_id=c.id and reply.user_id<>person
            join public.comment_reactions reaction on reaction.comment_id=c.id
            where c.user_id=person and reaction.user_id=reply.user_id and reaction.reaction='like'
              and c.review_title='Título ' || c.entity_id and v.review_text='Reseña ' || c.entity_id) = 1;
        assert (select count(*) from public.activity_feed_page(array[person],null,100,null,null,null)
            where name = 'Música ' || entity_id
              and image = 'https://example.invalid/' || entity_id || '.jpg') = 33;
        assert public.accept_community_rules(person, 'test');
    end loop;

    assert not public.delete_songbox_account(first_person, 'wrong');
    assert public.delete_songbox_account(first_person, 'synthetic-only');
    assert not exists(select from public.app_users where id=first_person);
    assert not exists(select from public.favorites where user_id=first_person);
    assert (select count(*) from public.favorites where user_id=second_person) = 16;
    assert exists(select from public.reviews where user_id=second_person);
end $$;
rollback;
