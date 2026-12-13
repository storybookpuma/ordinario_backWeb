begin;
do $$
begin
    if current_database() <> 'songbox_rehearsal' or current_setting('songbox.restore_drill', true) is distinct from 'on'
        then raise exception 'Only run inside isolated restoration'; end if;
end;
$$;
update public.ratings set created_at = now() - interval '500 days' where entity_type='album';
insert into public.app_users(id, username, email, password_hash)
select md5('chart-'||i)::uuid, 'chart_'||i, 'chart_'||i||'@example.invalid', 'fixture'
from generate_series(1,20) i;
insert into public.ratings(user_id,entity_type,entity_id,rating,name,created_at)
select md5('chart-'||i)::uuid,'album',k,score,k,now()-age
from (values ('regional-a',10,1,interval '1 day'), ('regional-b',9,20,interval '2 days'),
             ('regional-c',2,20,interval '1 day'), ('regional-d',10,20,interval '400 days')) v(k,score,n,age)
cross join lateral generate_series(1,n) i;
insert into public.songbox_editorial_tags(catalog_item_id,genre,release_year)
select distinct catalog_item_id, 'Indie', 1995 from public.ratings where entity_id='regional-b';
insert into public.comments(id,user_id,entity_type,entity_id,comment_text)
values (md5('chart-review')::uuid,md5('chart-1')::uuid,'album','regional-a','Fixture');
insert into public.comments(user_id,entity_type,entity_id,comment_text,parent_id)
values (md5('chart-2')::uuid,'album','regional-a','Reply',md5('chart-review')::uuid);
set local role service_role;
do $$
declare
    chart jsonb;
    f text := 'public.songbox_community_chart(text,integer,text,integer,integer,text,integer)';
begin
    assert not has_function_privilege('anon', f, 'execute');
    assert not has_function_privilege('authenticated', f, 'execute');
    assert not has_table_privilege('authenticated', 'public.songbox_editorial_tags', 'insert');
    chart := public.songbox_community_chart('album',1,'weighted',7,1,null,null);
    assert chart->'items'->0 @> '{"entityId":"regional-b","averageRating":9,"ratingCount":20}',chart::text;
    assert chart->'genres' = '["Indie"]' and chart->'decades' = '[1990]';
    assert public.songbox_community_chart('album',1,'average',7,1,null,null)#>>'{items,0,entityId}' = 'regional-a';
    assert public.songbox_community_chart('album',1,'votes',7,1,null,null)#>>'{items,0,entityId}' = 'regional-b';
    assert public.songbox_community_chart('album',1,'weighted',0,5,null,null)#>>'{items,0,entityId}' = 'regional-d';
    assert public.songbox_community_chart('album',1,'weighted',365,5,'Indie',1990)#>>'{items,0,entityId}' = 'regional-b';
    assert public.songbox_community_chart('album',1,'weighted',30,5,'Indie',1980)->'items' = '[]';
    assert public.songbox_community_chart('album',1,'weighted',7,25,null,null)->'items' = '[]';
    chart := public.songbox_community_chart('album',50,'reviews',7,1,null,null);
    assert chart->'items'->0 @> '{"entityId":"regional-a","reviewCount":1}',chart::text;
    assert not exists (select from jsonb_array_elements(chart->'items') i where i->>'entityId' in ('regional-b', 'regional-c'));
    assert public.songbox_community_chart('song',50,'reviews',7,1,'Indie',null)->'items' = '[]';
end;
$$;
rollback;
