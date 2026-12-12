-- Aggregate all votes exactly, then look up legacy display fields for the winners only.
create or replace function public.top_rated_entities(p_entity_type text, p_limit integer default 20)
returns table(entity_id text, average_rating double precision, rating_count integer,
              name text, image text, artist text)
language sql stable security invoker set search_path = '' as $$
    with ranked as materialized (
        select r.entity_id, avg(r.rating)::double precision as average_rating,
               count(*)::integer as rating_count
        from public.ratings r
        where r.entity_type = p_entity_type
        group by r.entity_id
        order by average_rating desc, rating_count desc, r.entity_id
        limit least(greatest(coalesce(p_limit, 20), 1), 100)
    )
    select p.entity_id, p.average_rating, p.rating_count,
           coalesce(saved.name, d.name), coalesce(saved.image, d.image),
           coalesce(saved.artist, d.artist)
    from ranked p
    left join lateral (
        select (array_agg(r.name order by r.created_at desc, r.id desc)
                   filter (where nullif(r.name, '') is not null))[1] as name,
               (array_agg(r.image order by r.created_at desc, r.id desc)
                   filter (where nullif(r.image, '') is not null))[1] as image,
               (array_agg(r.artist order by r.created_at desc, r.id desc)
                   filter (where nullif(r.artist, '') is not null))[1] as artist
        from public.ratings r
        where r.entity_type = p_entity_type and r.entity_id = p.entity_id
          and (r.name is not null or r.image is not null or r.artist is not null)
    ) saved on true
    left join public.catalog_display d on d.provider = 'spotify'
        and d.entity_type = p_entity_type and d.external_id = p.entity_id
    order by p.average_rating desc, p.rating_count desc, p.entity_id;
$$;
revoke all on function public.top_rated_entities(text, integer) from public, anon, authenticated;
grant execute on function public.top_rated_entities(text, integer) to service_role;
