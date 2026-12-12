begin;
do $$
declare u uuid; item uuid; signal uuid; key text := gen_random_uuid()::text;
begin
    insert into public.app_users(username,email,password_hash)
        values ('catalog-'||key,key||'@example.invalid','fixture') returning id into u;
    insert into public.music_entities(entity_type,spotify_id,name,image)
        values ('album',key,'Album fixture','https://example.invalid/cover');
    insert into public.ratings(user_id,entity_type,entity_id,rating)
        values (u,'album',key,9) returning catalog_item_id into item;
    insert into public.music_signals(user_id,source,signal_type,entity_type,entity_id)
        values (u,'songbox','rating','album',key) returning catalog_item_id into signal;
    if item is null or item is distinct from signal then raise exception 'Identity mismatch'; end if;
    if not exists (select from public.activity_feed_page(array[u],null,5,null,null,null)
        where name='Album fixture' and image='https://example.invalid/cover') then
        raise exception 'Missing feed card';
    end if;
    if not exists (select from public.catalog_display where catalog_item_id=item
        and external_id=key and name='Album fixture') then raise exception 'Display missing'; end if;
    insert into public.music_signals(user_id,source,signal_type,entity_type,entity_id)
        values (u,'spotify_import','imported_play','song',key) returning catalog_item_id into signal;
    if signal is not null then raise exception 'Imported event linked'; end if;
    if has_table_privilege('anon','public.catalog_display','select')
       or has_table_privilege('authenticated','public.catalog_display','select') then
        raise exception 'Display view exposed';
    end if;
end $$;
rollback;
