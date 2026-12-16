-- Only the authenticated server supplies the account ID. Never expose another user's queue.
create or replace function public.songbox_pending_favorites(p_user_id uuid)
returns table(entity_type text, entity_id text, name text, image text, artist text)
language sql stable security invoker set search_path = '' as $$
  select f.entity_type, f.entity_id, f.name, f.image, f.artist
  from public.favorites f
  where f.user_id = p_user_id and not exists (
    select 1 from public.ratings r
    where r.user_id = f.user_id and r.entity_type = f.entity_type and r.entity_id = f.entity_id
  )
  order by f.created_at desc, f.id desc
  limit 5;
$$;
revoke all on function public.songbox_pending_favorites(uuid) from public, anon, authenticated;
grant execute on function public.songbox_pending_favorites(uuid) to service_role;
