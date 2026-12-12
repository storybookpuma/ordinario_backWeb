-- Only callable by the server after resolving the authenticated account.
-- A manual upload and a Spotify OAuth connection have separate lifecycles.
create or replace function public.clear_spotify_data(p_user_id uuid, p_imports_only boolean)
returns boolean language plpgsql security invoker set search_path = ''
as $$
begin
  if p_imports_only is null then raise exception 'Missing scope'; end if;
  perform 1 from public.app_users where id = p_user_id for update;
  if not found then return false; end if;

  if p_imports_only then
    delete from public.music_signals where user_id = p_user_id and source = 'spotify_import';
    delete from public.spotify_import_batches where user_id = p_user_id;
  else
    update public.app_users set spotify_access_token = null, spotify_refresh_token = null,
      spotify_token_expires_at = null, last_spotify_sync_at = null where id = p_user_id;
    delete from public.spotify_profiles where user_id = p_user_id;
    delete from public.spotify_sync_snapshots where user_id = p_user_id;
    delete from public.music_signals where user_id = p_user_id and source = 'spotify_api';
  end if;
  -- The derived profile can contain data from either source.
  delete from public.taste_profiles where user_id = p_user_id;
  update public.app_users set last_taste_profile_computed_at = null where id = p_user_id;
  return true;
end;
$$;
revoke all on function public.clear_spotify_data(uuid, boolean) from public, anon, authenticated;
grant execute on function public.clear_spotify_data(uuid, boolean) to service_role;
