-- Run with ON_ERROR_STOP against an isolated database with the migrations applied.
begin;
do $$
declare
  a uuid := gen_random_uuid();
  b uuid := gen_random_uuid();
  u uuid;
begin
  assert not has_function_privilege('anon','public.clear_spotify_data(uuid,boolean)','EXECUTE');
  assert not has_function_privilege('authenticated','public.clear_spotify_data(uuid,boolean)','EXECUTE');
  assert has_function_privilege('service_role','public.clear_spotify_data(uuid,boolean)','EXECUTE');
  foreach u in array array[a,b] loop
    insert into public.app_users(id,username,email,password_hash,spotify_access_token,spotify_refresh_token,
      spotify_token_expires_at,last_spotify_sync_at,last_taste_profile_computed_at)
      values (u,u::text,u::text||'@example.invalid','fixture','access','refresh',123,now(),now());
    insert into public.favorites(user_id,entity_type,entity_id) values(u,'song','favorite');
    insert into public.ratings(user_id,entity_type,entity_id,rating) values(u,'song','rating',7);
    insert into public.reviews(user_id,entity_type,entity_id,review_text) values(u,'song','review','fixture');
    insert into public.spotify_profiles(user_id) values(u);
    insert into public.spotify_sync_snapshots(user_id,sync_type,status) values(u,'sync','completed');
    insert into public.taste_profiles(user_id) values(u);
    insert into public.spotify_import_batches(user_id) values(u);
    insert into public.music_signals(user_id,source,signal_type,entity_type)
      select u,src,'fixture','song' from unnest(array['songbox','spotify_api','spotify_import']) src;
  end loop;
  assert public.clear_spotify_data(a,false);
  assert public.clear_spotify_data(a,false);
  assert exists(select from public.app_users where id=a and spotify_access_token is null and spotify_refresh_token is null
    and spotify_token_expires_at is null and last_spotify_sync_at is null and last_taste_profile_computed_at is null);
  assert not exists(select from public.spotify_profiles where user_id=a);
  assert not exists(select from public.spotify_sync_snapshots where user_id=a);
  assert not exists(select from public.taste_profiles where user_id=a);
  assert not exists(select from public.music_signals where user_id=a and source='spotify_api');
  assert exists(select from public.music_signals where user_id=a and source='spotify_import');
  assert exists(select from public.spotify_import_batches where user_id=a);
  assert exists(select from public.app_users where id=b and spotify_access_token='access');
  assert (select count(*) from public.music_signals where user_id=b)=3;
  assert public.clear_spotify_data(a,true);
  assert not exists(select from public.spotify_import_batches where user_id=a);
  assert (select count(*) from public.music_signals where user_id=a)=1;
  assert exists(select from public.music_signals where user_id=a and source='songbox');
  assert exists(select from public.reviews where user_id=a);
  assert exists(select from public.ratings where user_id=a);
  assert exists(select from public.favorites where user_id=a);
  assert public.clear_spotify_data(b,true);
  assert exists(select from public.spotify_profiles where user_id=b);
  assert exists(select from public.music_signals where user_id=b and source='spotify_api');
  assert exists(select from public.app_users where id=b and spotify_refresh_token='refresh');
end $$;
rollback;
