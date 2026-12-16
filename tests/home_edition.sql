begin;
insert into app_users(id,username,email,password_hash) values
('00000000-0000-4000-8000-000000000001','qa6bfirst','qa6bfirst@example.invalid','fixture'),
('00000000-0000-4000-8000-000000000002','qa6bsecond','qa6bsecond@example.invalid','fixture');
insert into favorites(user_id,entity_type,entity_id,created_at)
select '00000000-0000-4000-8000-000000000001','song','fixture-'||n, now() + n * interval '1 second'
from generate_series(1,1205) as n;
insert into ratings(user_id,entity_type,entity_id,rating)
select user_id,entity_type,entity_id,9 from favorites
where user_id='00000000-0000-4000-8000-000000000001'
and entity_id not in ('fixture-1','fixture-2','fixture-3','fixture-4','fixture-5','fixture-6');
insert into favorites(user_id,entity_type,entity_id) values
('00000000-0000-4000-8000-000000000002','album','fixture-1'),
('00000000-0000-4000-8000-000000000002','song','fixture-1');
insert into ratings(user_id,entity_type,entity_id,rating) values
('00000000-0000-4000-8000-000000000002','song','fixture-1',7);
do $$
declare
 a uuid := '00000000-0000-4000-8000-000000000001';
 b uuid := '00000000-0000-4000-8000-000000000002';
begin
 assert (select array_agg(entity_id) from songbox_pending_favorites(a)) =
    array['fixture-6','fixture-5','fixture-4','fixture-3','fixture-2'];
 assert (select entity_type from songbox_pending_favorites(b)) = 'album';
 assert not has_function_privilege('authenticated', 'songbox_pending_favorites(uuid)', 'execute');
 assert not has_function_privilege('anon', 'songbox_pending_favorites(uuid)', 'execute');
 assert has_function_privilege('service_role', 'songbox_pending_favorites(uuid)', 'execute');
 delete from ratings where user_id=b;
 assert (select count(*) from songbox_pending_favorites(b)) = 2;
end $$;
rollback;
