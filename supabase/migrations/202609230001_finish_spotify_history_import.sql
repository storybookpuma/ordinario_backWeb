-- Publish a staged import and replace the previous history atomically.
-- Apply before deploying the backend that calls finish_spotify_history_import.
create or replace function public.finish_spotify_history_import(
  p_user_id uuid,
  p_batch_id uuid,
  p_processed integer,
  p_summary jsonb,
  p_replace boolean
) returns void
language plpgsql
set search_path = ''
as $$
declare
  v_status text;
begin
  -- Serialize publication of concurrent imports for the same user.
  perform 1 from public.app_users where id = p_user_id for update;

  select status into v_status
  from public.spotify_import_batches
  where id = p_batch_id and user_id = p_user_id
  for update;

  if v_status is null then
    raise exception 'Import batch not found for user';
  end if;
  if v_status = 'completed' then
    return;
  end if;
  if v_status <> 'processing' then
    raise exception 'Import batch is not processing';
  end if;
  if p_replace and p_processed = 0 then
    raise exception 'Cannot replace history with an empty import';
  end if;

  if p_replace then
    delete from public.music_signals
    where user_id = p_user_id
      and source = 'spotify_import'
      and import_batch_id is distinct from p_batch_id
      and (
        import_batch_id is null
        or exists (
          select 1 from public.spotify_import_batches previous_batch
          where previous_batch.id = music_signals.import_batch_id
            and previous_batch.status = 'completed'
        )
      );
  end if;

  update public.spotify_import_batches
  set status = 'completed',
      processed_items = p_processed,
      total_items = p_processed,
      summary = p_summary,
      completed_at = now()
  where id = p_batch_id and user_id = p_user_id;
end;
$$;

revoke execute on function public.finish_spotify_history_import(uuid, uuid, integer, jsonb, boolean) from public, anon, authenticated;
grant execute on function public.finish_spotify_history_import(uuid, uuid, integer, jsonb, boolean) to service_role;
