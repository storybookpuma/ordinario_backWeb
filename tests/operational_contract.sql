-- Run with psql -v ON_ERROR_STOP=1 "$TEST_DATABASE_URL" -f tests/operational_contract.sql
-- All synthetic records are rolled back. No persistent changes.
begin;
do $$
declare u uuid; b uuid; previous uuid; n bigint; suffix text := gen_random_uuid()::text;
begin
  insert into public.app_users(username,email,password_hash)
    values('ops-'||suffix,'ops-'||suffix||'@example.invalid','synthetic-only') returning id into u;
  insert into public.spotify_import_batches(user_id,status) values(u,'completed') returning id into previous;
  insert into public.music_signals(user_id,source,signal_type,entity_type,entity_id,import_batch_id)
    values(u,'spotify_import','imported_play','song','old-track',previous);
  insert into public.spotify_import_batches(user_id,status) values(u,'processing') returning id into b;
  insert into public.spotify_import_staging(user_id,source,signal_type,entity_type,entity_id,import_batch_id)
    values(u,'spotify_import','imported_play','song','new-track',b);
  select count(*) into n from public.music_signals where user_id=u;
  if n <> 1 then raise exception 'In-flight signals exposed'; end if;
  begin
    perform public.finish_spotify_history_import(u,b,2,'{}',true);
    raise exception 'Expected incomplete import failure';
  exception when others then
    if sqlerrm <> 'Incomplete or empty import' then raise; end if;
  end;
  if not exists(select 1 from public.music_signals where user_id=u and entity_id='old-track') then
    raise exception 'Previous history lost';
  end if;
  perform public.finish_spotify_history_import(u,b,1,'{}',true);
  perform public.finish_spotify_history_import(u,b,1,'{}',true);
  select count(*) into n from public.music_signals where user_id=u;
  if n <> 1 or not exists(select 1 from public.music_signals where user_id=u and entity_id='new-track') then
    raise exception 'Atomic or idempotent publication failed';
  end if;
  if exists(select 1 from public.spotify_import_staging where import_batch_id=b) then raise exception 'Staging not cleaned'; end if;
  if has_function_privilege('anon','public.finish_spotify_history_import(uuid,uuid,integer,jsonb,boolean)','EXECUTE') then
    raise exception 'RPC exposed';
  end if;
  if has_table_privilege('anon','public.app_users','SELECT') then raise exception 'Users exposed'; end if;
end $$;
rollback;
