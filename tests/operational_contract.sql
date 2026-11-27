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
-- Tied timestamps within one table and across sources, with a blocked author
-- ahead of the visible rows. Test the SQL ordering/limit rather than mock it.
do $$
declare
  author uuid; excluded uuid;
  tie timestamptz := '2026-01-01 10:00:00+00';
  high uuid := '11000000-0000-0000-0000-000000000002';
  low uuid := '11000000-0000-0000-0000-000000000001';
  cross_id uuid := '11000000-0000-0000-0000-000000000003';
  kinds smallint[]; ids uuid[];
begin
  insert into public.app_users(username,email,password_hash)
    values('activity-visible', 'activity-visible@example.invalid', 'synthetic') returning id into author;
  insert into public.app_users(username,email,password_hash)
    values('activity-blocked', 'activity-blocked@example.invalid', 'synthetic') returning id into excluded;
  insert into public.comments(id,entity_type,entity_id,user_id,comment_text,created_at) values
    (high,'song','activity-test',author,'first',tie),
    (low,'song','activity-test',author,'second',tie),
    ('11000000-0000-0000-0000-000000000004','song','activity-test',excluded,'excluded',tie + interval '1 minute');
  insert into public.ratings(id,user_id,entity_type,entity_id,rating,created_at) values
    (high,author,'song','activity-test',9,tie);
  insert into public.favorites(id,user_id,entity_type,entity_id,created_at) values
    (cross_id,author,'song','activity-test',tie);
  select array_agg(event_kind), array_agg(event_id) into kinds, ids
    from public.activity_feed_page(array[author,excluded],array[excluded],2,null,null,null);
  if kinds is distinct from array[3,3]::smallint[] or ids is distinct from array[high,low] then
    raise exception 'First activity page did not filter blocks before LIMIT or order tied rows';
  end if;
  select array_agg(event_kind), array_agg(event_id) into kinds, ids
    from public.activity_feed_page(array[author,excluded],array[excluded],2,tie,3::smallint,low);
  if kinds is distinct from array[2,1]::smallint[] or ids is distinct from array[high,cross_id] then
    raise exception 'Activity cursor skipped/duplicated events with the same timestamp across sources';
  end if;
  if exists (select from public.activity_feed_page(array[author],array[]::uuid[],2,tie,null,null)) then
    raise exception 'Legacy timestamp cursor did not stay strict';
  end if;
  if has_function_privilege('anon','public.activity_feed_page(uuid[],uuid[],integer,timestamptz,smallint,uuid)','EXECUTE')
     or has_function_privilege('authenticated','public.activity_feed_page(uuid[],uuid[],integer,timestamptz,smallint,uuid)','EXECUTE')
     or not has_function_privilege('service_role','public.activity_feed_page(uuid[],uuid[],integer,timestamptz,smallint,uuid)','EXECUTE') then
    raise exception 'Activity RPC grants are not backend-only';
  end if;
end $$;

-- Synthetic subscription reconciliation against the actual database routine.
do $$
declare
  u uuid;
  result jsonb;
  receipt jsonb := '{"id":"sql-fixture-plus-renew","type":"RENEWAL","occurred_at":"2026-11-27T22:00:00Z"}';
  auth_signature text := 'public.reconcile_revenuecat_entitlement(uuid,bigint,boolean,timestamptz,text,timestamptz,jsonb)';
begin
  insert into public.app_users(username,email,password_hash)
    values('billing-state-fixture','billing-state-fixture@example.invalid','synthetic') returning id into u;
  result := public.reconcile_revenuecat_entitlement(u,200,true,now()+interval '1 day','app_store',now(),receipt);
  if result->>'outcome' <> 'applied' or result->>'plan' <> 'plus' then
    raise exception 'Renewal did not apply';
  end if;
  result := public.reconcile_revenuecat_entitlement(u,300,false,null,'revenuecat',null,receipt);
  if result->>'outcome' <> 'duplicate' or result->>'plan' <> 'plus' then
    raise exception 'Duplicate delivery changed the account';
  end if;
  result := public.reconcile_revenuecat_entitlement(u,100,false,null,'revenuecat',null,null);
  if result->>'outcome' <> 'stale_snapshot' or result->>'plan' <> 'plus' then
    raise exception 'Older snapshot revoked Plus';
  end if;
  if (select count(*) from public.subscription_events where user_id=u and reconciled_at is not null) <> 1 then
    raise exception 'Incorrect reconciliation receipts';
  end if;
  if has_function_privilege('anon',auth_signature,'EXECUTE')
     or has_function_privilege('authenticated',auth_signature,'EXECUTE')
     or not has_function_privilege('service_role',auth_signature,'EXECUTE') then
    raise exception 'Billing RPC grants are not backend-only';
  end if;
end $$;
rollback;
