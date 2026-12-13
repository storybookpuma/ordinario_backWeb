begin;
do $$
begin
    if current_database() <> 'songbox_rehearsal' or current_setting('songbox.restore_drill', true) is distinct from 'on'
        then raise exception 'Only run inside isolated restoration'; end if;
end;
$$;
insert into public.ratings(user_id,entity_type,entity_id,rating,name)
select u.id,k,'test-'||k||i,case when i=7 then 10 else 8 end,'Work '||i
from public.app_users u cross join generate_series(1,7) i cross join (values ('song'),('album')) kinds(k)
where i<>2 or u.id=(select id from public.app_users order by id limit 1);
set local role service_role;
select public.credit_rated_work(entity_type,entity_id,array['guest','main','main'])
from public.ratings where entity_id like 'test-%';
do $$
declare page jsonb;
begin
    assert not has_function_privilege('authenticated','public.credit_rated_work(text,text,text[])','execute');
    assert not has_function_privilege('anon','public.songbox_artist_highlights(text)','execute');
    page := public.songbox_artist_highlights('main');
    assert page=public.songbox_artist_highlights('guest');
    assert public.songbox_artist_highlights('other')='[]';
    assert jsonb_array_length(page)=8,page::text;
    assert page->0 @> '{"entityId":"test-album7","averageRating":10,"ratingCount":2}';
    assert page->1 @> '{"entityId":"test-song7","averageRating":10,"ratingCount":2}';
    assert (select count(*) from jsonb_array_elements(page) x where x->>'entityType'='song')=5;
    assert not exists(select from jsonb_array_elements(page) x where x->>'ratingCount'='1');
end;
$$;
reset role;
delete from public.ratings where entity_id='test-album7';
update public.ratings set rating=1 where entity_id='test-song7';
do $$ begin
    assert not exists (select from jsonb_array_elements(public.songbox_artist_highlights('main')) x
        where x->>'entityId' in ('test-album7','test-song7'));
end; $$;
rollback;
