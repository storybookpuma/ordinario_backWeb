-- Optional tags authored by SongBox editors. No backfill from provider metadata.
create table public.songbox_editorial_tags (
    catalog_item_id uuid primary key references public.catalog_items(id) on delete cascade,
    genre text check (genre = btrim(genre) and length(genre) between 1 and 40),
    release_year integer check (release_year between 1800 and 2099),
    check (genre is not null or release_year is not null)
);
alter table public.songbox_editorial_tags enable row level security;
revoke all on public.songbox_editorial_tags from public, anon, authenticated;
grant select on public.songbox_editorial_tags to service_role;

create index idx_chart_votes on public.ratings (entity_type, created_at, catalog_item_id) include (rating);
create index idx_chart_reviews on public.comments (entity_type, created_at, catalog_item_id)
    where parent_id is null;

-- Rate and filter by internal identity before resolving any display references.
create function public.songbox_community_chart(
    p_entity_type text, p_limit integer, p_sort text, p_days integer, p_votes integer,
    p_genre text, p_decade integer
) returns jsonb language sql stable security invoker set search_path = '' as $$
with votes as materialized (
    select r.catalog_item_id as id, sum(r.rating) as points, count(*) as n
    from public.ratings r
    where r.entity_type = p_entity_type and r.catalog_item_id is not null
      and (p_days = 0 or r.created_at >= now() - p_days * interval '24 hours')
    group by r.catalog_item_id
), baseline as (
    select sum(points) / nullif(sum(n), 0) as mean from votes
), reviews as (
    select c.catalog_item_id as id, count(*) as n
    from public.comments c
    where p_sort = 'reviews' and c.entity_type = p_entity_type and c.parent_id is null
      and (p_days = 0 or c.created_at >= now() - p_days * interval '24 hours')
    group by c.catalog_item_id
), tags as materialized (
    select t.catalog_item_id as id, t.genre, case when p_entity_type <> 'artist' then t.release_year / 10 * 10 end as decade
    from public.songbox_editorial_tags t join votes v on v.id = t.catalog_item_id
), eligible as (
    select v.id, v.n, v.points::numeric / v.n as average, coalesce(c.n, 0) as reviews,
           (v.points + 5 * b.mean) / (v.n + 5) as weighted
    from votes v cross join baseline b
    left join reviews c on c.id=v.id
    left join tags t on t.id=v.id
    where v.n >= p_votes and (p_genre is null or t.genre=p_genre)
      and (p_decade is null or t.decade=p_decade)
      and (p_sort <> 'reviews' or c.n > 0)
), winners as materialized (
    select *, case p_sort when 'votes' then n when 'reviews' then reviews
             when 'average' then average else weighted end as score
    from eligible
    order by score desc, n desc, average desc, id
    limit least(greatest(coalesce(p_limit, 20), 1), 50)
), cards as (
    select w.score, w.n, w.average, w.id, jsonb_build_object(
        'entityId', ref.external_id, 'averageRating', round(w.average, 2), 'ratingCount', w.n,
        'name', d.name, 'artist', d.artist, 'image', d.image
    ) || case when p_sort='reviews' then jsonb_build_object('reviewCount', w.reviews)
              else '{}'::jsonb end as item
    from winners w
    join lateral (
        select r.external_id from public.catalog_provider_refs r
        where r.catalog_item_id = w.id and r.provider = 'spotify' and r.entity_type=p_entity_type
        order by r.external_id limit 1
    ) ref on true
    left join public.catalog_display d on d.provider='spotify'
        and d.entity_type=p_entity_type and d.external_id=ref.external_id
)
select jsonb_build_object(
    'items', coalesce((select jsonb_agg(item order by score desc, n desc, average desc, id) from cards), '[]'::jsonb),
    'genres', array(select distinct genre from tags where genre is not null order by genre),
    'decades', array(select distinct decade from tags where decade is not null order by decade desc)
);
$$;
revoke all on function public.songbox_community_chart(text,integer,text,integer,integer,text,integer)
    from public, anon, authenticated;
grant execute on function public.songbox_community_chart(text,integer,text,integer,integer,text,integer)
    to service_role;
