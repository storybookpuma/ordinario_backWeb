-- Keep import/streaming history out of the first-party catalog.
alter table public.music_signals add column catalog_item_id uuid,
    add foreign key (catalog_item_id, entity_type) references public.catalog_items(id, entity_type),
    add constraint own_catalog_signal check (catalog_item_id is null or source = 'songbox');
create index idx_signals_catalog_item on public.music_signals(catalog_item_id)
    where catalog_item_id is not null;
create index idx_catalog_refs_item on public.catalog_provider_refs(catalog_item_id);

create function public.sync_songbox_signal_ref() returns trigger
language plpgsql security invoker set search_path = '' as $$
begin
    new.catalog_item_id := case when new.source = 'songbox' then
        public.resolve_catalog_ref('spotify', new.entity_type,
            coalesce(nullif(new.entity_id, ''), new.spotify_id)) end;
    return new;
end;
$$;
revoke all on function public.sync_songbox_signal_ref() from public, anon, authenticated;
grant execute on function public.sync_songbox_signal_ref() to service_role;
create trigger sync_songbox_signal_ref
before insert or update of source, entity_type, entity_id, spotify_id, catalog_item_id
on public.music_signals for each row execute function public.sync_songbox_signal_ref();
update public.music_signals set catalog_item_id = null where source = 'songbox';

-- Display through the provider mapping without copying artwork into the identity table.
-- Some old ratings have display fields even when there is no music_entities row.
create view public.catalog_display with (security_invoker = true) as
select ref.catalog_item_id, ref.entity_type, ref.provider, ref.external_id,
       coalesce(nullif(m.name, ''), saved.name) as name,
       coalesce(nullif(m.image, ''), saved.image) as image,
       coalesce(nullif(m.artist, ''), saved.artist) as artist
from public.catalog_provider_refs ref
left join public.music_entities m on ref.provider = 'spotify'
    and m.entity_type = ref.entity_type and m.spotify_id = ref.external_id
left join lateral (
    select r.name, r.image, r.artist from public.ratings r
    where r.catalog_item_id = ref.catalog_item_id and r.entity_id = ref.external_id
      and ref.provider = 'spotify' and (r.name is not null or r.image is not null)
    order by (r.image is not null and r.name is not null) desc, r.created_at desc, r.id desc
    limit 1
) saved on true;
revoke all on public.catalog_display from public, anon, authenticated;
grant select on public.catalog_display to service_role;

-- Enrich the bounded page only. Preserve the original function signature.
create or replace function public.activity_feed_page(
  p_user_ids uuid[], p_excluded_user_ids uuid[], p_limit int,
  p_before timestamptz, p_before_kind smallint, p_before_id uuid
)
returns table (
  type text, entity_type text, entity_id text, user_id uuid, comment_id uuid,
  username text, user_photo text, text text, rating int, name text, image text,
  artist text, occurred_at timestamptz, event_kind smallint, event_id uuid
)
language sql stable set search_path = '' as $$
  with candidates as (
    (
      select 'comment'::text, c.entity_type, c.entity_id, c.user_id, c.id,
        c.comment_text, null::int, c.name, c.image, c.artist, c.created_at, 3::smallint, c.id
      from public.comments c
      where c.parent_id is null
        and (p_user_ids is null or c.user_id = any(p_user_ids))
        and (p_excluded_user_ids is null or c.user_id <> all(p_excluded_user_ids))
        and (p_before is null or (
          c.created_at <= p_before
          and (c.created_at < p_before or (3::smallint, c.id) < (p_before_kind, p_before_id))
        ))
      order by c.created_at desc, c.id desc limit least(greatest(p_limit, 1), 100)
    )
    union all
    (
      select 'rating'::text, r.entity_type, r.entity_id, r.user_id, null::uuid,
        null::text, r.rating, r.name, r.image, r.artist, r.created_at, 2::smallint, r.id
      from public.ratings r
      where (p_user_ids is null or r.user_id = any(p_user_ids))
        and (p_excluded_user_ids is null or r.user_id <> all(p_excluded_user_ids))
        and (p_before is null or (
          r.created_at <= p_before
          and (r.created_at < p_before or (2::smallint, r.id) < (p_before_kind, p_before_id))
        ))
      order by r.created_at desc, r.id desc limit least(greatest(p_limit, 1), 100)
    )
    union all
    (
      select 'favorite'::text, f.entity_type, f.entity_id, f.user_id, null::uuid,
        null::text, null::int, f.name, f.image, f.artist, f.created_at, 1::smallint, f.id
      from public.favorites f
      where (p_user_ids is null or f.user_id = any(p_user_ids))
        and (p_excluded_user_ids is null or f.user_id <> all(p_excluded_user_ids))
        and (p_before is null or (
          f.created_at <= p_before
          and (f.created_at < p_before or (1::smallint, f.id) < (p_before_kind, p_before_id))
        ))
      order by f.created_at desc, f.id desc limit least(greatest(p_limit, 1), 100)
    )
  ), page as (
    select * from candidates
      as a(type, entity_type, entity_id, user_id, comment_id, body, rating, name, image, artist, occurred_at, event_kind, event_id)
      order by a.occurred_at desc, a.event_kind desc, a.event_id desc
      limit least(greatest(p_limit, 1), 100)
  )
  select a.type, a.entity_type, a.entity_id, a.user_id, a.comment_id,
    coalesce(u.username, 'Usuario'), u.profile_picture, a.body, a.rating,
    coalesce(nullif(a.name, ''), d.name), coalesce(nullif(a.image, ''), d.image),
    coalesce(nullif(a.artist, ''), d.artist), a.occurred_at, a.event_kind, a.event_id
  from page a left join public.app_users u on u.id = a.user_id
  left join public.catalog_display d on d.provider = 'spotify' and d.entity_type = a.entity_type and d.external_id = a.entity_id
  order by a.occurred_at desc, a.event_kind desc, a.event_id desc;
$$;

-- Make the RPC usable by older clients even when a rating has no display fields.
create or replace function public.top_rated_entities(p_entity_type text, p_limit integer default 20)
returns table(entity_id text, average_rating double precision, rating_count integer,
              name text, image text, artist text)
language sql stable security invoker set search_path = '' as $$
    with ranked as (
        select r.entity_id, avg(r.rating)::double precision as average_rating,
               count(*)::integer as rating_count,
               (array_agg(r.name order by r.created_at desc, r.id desc)
                   filter (where nullif(r.name, '') is not null))[1] as name,
               (array_agg(r.image order by r.created_at desc, r.id desc)
                   filter (where nullif(r.image, '') is not null))[1] as image,
               (array_agg(r.artist order by r.created_at desc, r.id desc)
                   filter (where nullif(r.artist, '') is not null))[1] as artist
        from public.ratings r where r.entity_type = p_entity_type
        group by r.entity_id
        order by average_rating desc, rating_count desc, r.entity_id
        limit least(greatest(coalesce(p_limit, 20), 1), 100)
    )
    select p.entity_id, p.average_rating, p.rating_count,
           coalesce(p.name, d.name), coalesce(p.image, d.image), coalesce(p.artist, d.artist)
    from ranked p
    left join public.catalog_display d on d.provider = 'spotify'
        and d.entity_type = p_entity_type and d.external_id = p.entity_id
    order by p.average_rating desc, p.rating_count desc, p.entity_id;
$$;
revoke all on function public.top_rated_entities(text, integer) from public, anon, authenticated;
grant execute on function public.top_rated_entities(text, integer) to service_role;
