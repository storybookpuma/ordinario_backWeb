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
-- The personal journal uses the same root comments that the app publishes as reviews.
do $$
declare
  author uuid; visitor uuid; review_id uuid; reply_id uuid; review_page record;
  tie timestamptz := '2026-02-01 12:00:00+00';
  title_id text := 'journal-' || gen_random_uuid()::text;
  row_ids uuid[] := array[]::uuid[];
  first_event record; second_event record; third_event record;
  journal_rpc text := 'public.profile_music_journal(uuid,text,integer,timestamptz,uuid,uuid)';
  pin_rpc text := 'public.set_profile_featured_review(uuid,uuid)';
begin
  insert into public.app_users(username,email,password_hash)
    values(title_id,title_id || '@example.invalid','synthetic') returning id into author;
  insert into public.app_users(username,email,password_hash)
    values(title_id || '-visitor',title_id || '-visitor@example.invalid','synthetic') returning id into visitor;
  insert into public.music_entities(entity_type,spotify_id,name,image)
    values('song',title_id,'Nombre del catálogo','https://example.invalid/journal.jpg');
  insert into public.comments(entity_type,entity_id,user_id,comment_text,created_at)
    values('song',title_id,author,'Reseña anterior',tie) returning id into review_id;
  insert into public.comments(entity_type,entity_id,user_id,comment_text,created_at,parent_id)
    values('song',title_id,author,'Respuesta',tie,review_id) returning id into reply_id;
  insert into public.comments(entity_type,entity_id,user_id,comment_text,created_at)
    values('song',title_id,visitor,'Reseña de otra persona',tie);
  insert into public.comments(entity_type,entity_id,user_id,comment_text,created_at)
    values('profile',visitor::text,author,'Mensaje en un perfil',tie);
  insert into public.ratings(user_id,entity_type,entity_id,rating,created_at)
    values(author,'song',title_id,8,tie);
  insert into public.music_signals(user_id,source,signal_type,entity_type,spotify_id,occurred_at)
    values(author,'spotify_import','imported_play','song',title_id,tie),
          (author,'spotify_api','top_track','song',title_id,tie);
  select * into review_page from public.profile_music_journal(author,'review',10,null,null,null);
  if review_page.id is distinct from review_id or review_page.rating is distinct from 8
     or review_page.name is distinct from 'Nombre del catálogo'
     or review_page.review_text is distinct from 'Reseña anterior'
     or (select count(*) from public.profile_music_journal(author,'review',10,null,null,null)) <> 1 then
    raise exception 'Incorrect archived review projection';
  end if;

  if (select review_title from public.profile_music_journal_page(author,'review',1,null,null,null,review_id)) is not null then
    raise exception 'Older reviews must remain readable without a title';
  end if;
  update public.comments set review_title = 'Título de prueba' where id = review_id;
  if (select review_title from public.profile_music_journal_page(author,'review',1,null,null,null,review_id))
     is distinct from 'Título de prueba' then
    raise exception 'The journal must expose the saved review title';
  end if;
  begin
    update public.comments set review_title = 'No es una reseña' where id = reply_id;
    raise exception 'Replies cannot have review titles';
  exception when check_violation then
    null;
  end;

  select * into first_event from public.profile_music_journal(author,'all',1,null,null,null);
  select * into second_event from public.profile_music_journal(author,'all',1,first_event.occurred_at,first_event.id,null);
  select * into third_event from public.profile_music_journal(author,'all',1,second_event.occurred_at,second_event.id,null);
  row_ids := array[first_event.id, second_event.id, third_event.id];
  if (select count(distinct id) from unnest(row_ids) as rows(id)) <> 3
     or exists(select 1 from public.profile_music_journal(author,'all',1,third_event.occurred_at,third_event.id,null)) then
    raise exception 'Journal pagination must include each review, rating and listen exactly once';
  end if;

  if public.set_profile_featured_review(visitor,review_id)
     or public.set_profile_featured_review(author,reply_id) then
    raise exception 'Featured review must be a root music review owned by the author';
  end if;
  if not public.set_profile_featured_review(author,review_id) then
    raise exception 'The author should be able to pin a root review';
  end if;
  if not exists(select 1 from public.profile_featured_reviews where user_id=author and comment_id=review_id) then
    raise exception 'The featured review was not saved';
  end if;
  delete from public.comments where id=review_id;
  if exists(select 1 from public.profile_featured_reviews where user_id=author) then
    raise exception 'Deleting a review must remove its pin';
  end if;
  if has_table_privilege('anon','public.profile_featured_reviews','SELECT')
     or has_function_privilege('anon',journal_rpc,'EXECUTE')
     or has_function_privilege('authenticated',pin_rpc,'EXECUTE')
     or not has_function_privilege('service_role',journal_rpc,'EXECUTE')
     or not has_function_privilege('service_role',pin_rpc,'EXECUTE') then
    raise exception 'Journal and pin grants must be backend-only';
  end if;
end $$;

-- The diary page hides only provably equivalent API/archive plays and handles
-- equal UUIDs across different source tables without skipping rows.
do $$
declare
  viewer uuid; outsider uuid; track text := 'diary-audio-fixture';
  at_one timestamptz := '2026-11-28 01:00:00.101+00';
  at_two timestamptz := '2026-11-28 01:00:00.102+00';
  mixed_at timestamptz := '2026-11-28 02:00:00+00';
  clash uuid := '13500000-0000-0000-0000-000000000001';
  item record; row_count bigint;
  signature text := 'public.profile_music_journal_page(uuid,text,integer,timestamptz,uuid,smallint,uuid)';
begin
  insert into public.app_users(username,email,password_hash) values
    ('diary-audio-owner','diary-audio-owner@example.invalid','fixture') returning id into viewer;
  insert into public.app_users(username,email,password_hash) values
    ('diary-audio-other','diary-audio-other@example.invalid','fixture') returning id into outsider;
  insert into public.music_signals (user_id,source,signal_type,entity_type,entity_id,spotify_id,occurred_at)
  values
    (viewer,'spotify_api','recent_play','song',track,track,at_one),
    (viewer,'spotify_api','recent_play','song',track,track,at_one),
    (viewer,'spotify_import','imported_play','song',track,track,at_one),
    (viewer,'spotify_api','recent_play','song',track,track,at_two),
    (outsider,'spotify_import','imported_play','song',track,track,at_two);
  select count(*) into row_count
    from public.profile_music_journal_page(viewer,'play',10,null,null,null,null);
  if row_count <> 2 then raise exception 'Conservative listening dedup failed'; end if;
  select * into item from public.profile_music_journal_page(viewer,'play',1,null,null,null,null);
  if item.occurred_at <> at_two or item.source <> 'spotify_api' then
    raise exception 'Distinct time or other-user duplicate incorrectly suppressed';
  end if;
  select * into item
    from public.profile_music_journal_page(viewer,'play',1,item.occurred_at,item.id,item.event_kind,null);
  if item.occurred_at <> at_one or item.source <> 'spotify_import' then raise exception 'Archive precedence lost'; end if;

  insert into public.comments (id,user_id,entity_type,entity_id,created_at,comment_text,review_title)
    values (clash,viewer,'song',track,mixed_at,'fixture','Fixture title');
  insert into public.ratings (id,user_id,entity_type,entity_id,created_at,rating)
    values (clash,viewer,'song',track,mixed_at,7);
  select * into item from public.profile_music_journal_page(viewer,'all',1,null,null,null,null);
  if item.kind <> 'review' or item.review_title <> 'Fixture title' then raise exception 'Review title missing'; end if;
  select * into item
    from public.profile_music_journal_page(viewer,'all',1,item.occurred_at,item.id,item.event_kind,null);
  if item.kind <> 'rating' or item.id <> clash then raise exception 'Tuple cursor skipped tied event kind'; end if;
  select * into item from public.profile_music_journal_page(viewer,'all',1,mixed_at,clash,0::smallint,null);
  if item.kind <> 'play' then raise exception 'Legacy timestamp/UUID cursor did not stay strict'; end if;
  if has_function_privilege('anon',signature,'EXECUTE') or has_function_privilege('authenticated',signature,'EXECUTE')
     or not has_function_privilege('service_role',signature,'EXECUTE') then
    raise exception 'Diary page function grants are not backend-only';
  end if;
end $$;

rollback;
