create or replace function public.entity_comment_count(
  p_entity_type text,
  p_entity_id text
)
returns integer
language sql
stable
set search_path = ''
as $$
  select count(*)::integer
  from public.comments
  where entity_type = p_entity_type
    and entity_id = p_entity_id
    and parent_id is null;
$$;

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
      (array_agg(r.name order by r.created_at desc) filter (where r.name is not null))[1] as name,
      (array_agg(r.image order by r.created_at desc) filter (where r.image is not null))[1] as image,
      (array_agg(r.artist order by r.created_at desc) filter (where r.artist is not null))[1] as artist
    from public.ratings r
    where r.entity_type = p_entity_type
    group by r.entity_id
  )
  select entity_id, average_rating, rating_count, name, image, artist
  from ranked
  order by average_rating desc, rating_count desc
  limit least(greatest(coalesce(p_limit, 20), 1), 100);
$$;

revoke execute on function public.entity_comment_count(text, text) from public;
revoke execute on function public.entity_comment_count(text, text) from anon;
revoke execute on function public.entity_comment_count(text, text) from authenticated;
grant execute on function public.entity_comment_count(text, text) to service_role;

revoke execute on function public.top_rated_entities(text, integer) from public;
revoke execute on function public.top_rated_entities(text, integer) from anon;
revoke execute on function public.top_rated_entities(text, integer) from authenticated;
grant execute on function public.top_rated_entities(text, integer) to service_role;
