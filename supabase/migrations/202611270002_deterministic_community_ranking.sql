-- Preserve the RPC signature and service-only grants.
create or replace function public.top_rated_entities(
  p_entity_type text,
  p_limit integer default 20
)
returns table(
  entity_id text,
  average_rating double precision,
  rating_count integer,
  name text,
  image text,
  artist text
)
language sql
stable
set search_path = ''
as $$
  with ranked as (
    select
      r.entity_id,
      avg(r.rating)::double precision as average_rating,
      count(*)::integer as rating_count,
      (array_agg(r.name order by r.created_at desc, r.id desc) filter (where r.name is not null))[1] as name,
      (array_agg(r.image order by r.created_at desc, r.id desc) filter (where r.image is not null))[1] as image,
      (array_agg(r.artist order by r.created_at desc, r.id desc) filter (where r.artist is not null))[1] as artist
    from public.ratings r
    where r.entity_type = p_entity_type
    group by r.entity_id
  )
  select entity_id, average_rating, rating_count, name, image, artist
  from ranked
  order by average_rating desc, rating_count desc, entity_id asc
  limit least(greatest(coalesce(p_limit, 20), 1), 100);
$$;
