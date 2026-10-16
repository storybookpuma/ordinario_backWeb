-- In-flight imports must not be visible to Home/taste-profile/dashboard readers.
create table public.spotify_import_staging (like public.music_signals including defaults including constraints);
alter table public.spotify_import_staging add primary key (id);
alter table public.spotify_import_staging add foreign key (import_batch_id) references public.spotify_import_batches(id) on delete cascade;
create index spotify_import_staging_batch_idx on public.spotify_import_staging(import_batch_id);
alter table public.spotify_import_staging enable row level security;
revoke all on public.spotify_import_staging from anon, authenticated;
grant select, insert, update, delete on public.spotify_import_staging to service_role;

create or replace function public.finish_spotify_history_import(
  p_user_id uuid, p_batch_id uuid, p_processed integer, p_summary jsonb, p_replace boolean
) returns void language plpgsql set search_path = '' as $$
declare v_status text; v_count bigint;
begin
  perform 1 from public.app_users where id = p_user_id for update;
  select status into v_status from public.spotify_import_batches
    where id = p_batch_id and user_id = p_user_id for update;
  if v_status is null then raise exception 'Import batch not found for user'; end if;
  if v_status = 'completed' then return; end if;
  if v_status <> 'processing' then raise exception 'Import batch is not processing'; end if;
  select count(*) into v_count from public.spotify_import_staging
    where user_id = p_user_id and import_batch_id = p_batch_id;
  if v_count <> p_processed or (p_replace and p_processed = 0) then
    raise exception 'Incomplete or empty import';
  end if;
  if p_replace then
    delete from public.music_signals where user_id = p_user_id and source = 'spotify_import';
  end if;
  insert into public.music_signals
    (id,user_id,source,signal_type,entity_type,entity_id,spotify_id,strength,occurred_at,metadata,import_batch_id,created_at)
  select id,user_id,source,signal_type,entity_type,entity_id,spotify_id,strength,occurred_at,metadata,import_batch_id,created_at
    from public.spotify_import_staging where user_id = p_user_id and import_batch_id = p_batch_id;
  delete from public.spotify_import_staging where user_id = p_user_id and import_batch_id = p_batch_id;
  update public.spotify_import_batches set status = 'completed', processed_items = p_processed,
    total_items = p_processed, summary = p_summary, completed_at = now()
    where id = p_batch_id and user_id = p_user_id;
end $$;
revoke execute on function public.finish_spotify_history_import(uuid,uuid,integer,jsonb,boolean) from public, anon, authenticated;
grant execute on function public.finish_spotify_history_import(uuid,uuid,integer,jsonb,boolean) to service_role;

create function public.expire_spotify_imports(p_before timestamptz) returns integer
language plpgsql set search_path = '' as $$
declare affected integer;
begin
  if p_before > now() - interval '24 hours' then raise exception 'Retention must be at least 24 hours'; end if;
  with expired as (
    update public.spotify_import_batches set status = 'failed', error_message = 'Import expired; upload again.'
    where status in ('pending','processing') and created_at < p_before returning id
  ) delete from public.spotify_import_staging where import_batch_id in (select id from expired);
  get diagnostics affected = row_count;
  return affected;
end $$;
revoke execute on function public.expire_spotify_imports(timestamptz) from public, anon, authenticated;
grant execute on function public.expire_spotify_imports(timestamptz) to service_role;
