-- Internal credits only. No photos, names or listener data are copied.
create table public.songbox_artist_credits (
    artist_id uuid not null references public.catalog_items(id),
    work_id uuid not null references public.catalog_items(id),
    primary key (artist_id, work_id)
);
alter table public.songbox_artist_credits enable row level security;
revoke all on public.songbox_artist_credits from public, anon, authenticated;
grant select, insert on public.songbox_artist_credits to service_role;

create function public.credit_rated_work(p_kind text, p_work text, p_artists text[])
returns void language plpgsql security invoker set search_path = '' as $$
declare work uuid; artist text;
begin
    select r.catalog_item_id into work from public.catalog_provider_refs r
    where r.provider='spotify' and r.external_id=p_work and r.entity_type=p_kind
      and p_kind in ('song','album')
      and exists (select from public.ratings v where v.catalog_item_id=r.catalog_item_id);
    if work is null then return; end if;
    for artist in select distinct a from unnest(p_artists) a
        where a ~ '^[a-zA-Z0-9_-]{1,120}$' order by a limit 50 loop
        insert into public.songbox_artist_credits(artist_id,work_id)
        values(public.resolve_catalog_ref('spotify','artist',artist),work)
        on conflict do nothing;
    end loop;
end;
$$;
revoke all on function public.credit_rated_work(text,text,text[]) from public,anon,authenticated;
grant execute on function public.credit_rated_work(text,text,text[]) to service_role;

-- Resolve only existing, structured credits. Never infer identity from a display name.
select public.credit_rated_work(m.entity_type,m.spotify_id,
    array(select jsonb_array_elements_text(m.metadata->'artist_ids')))
from public.music_entities m
where jsonb_typeof(m.metadata->'artist_ids')='array'
  and (m.entity_type='song' or (m.entity_type='album' and m.metadata->>'albumType'='album'))
  and exists (select from public.ratings r where r.entity_type=m.entity_type and r.entity_id=m.spotify_id);

create function public.songbox_artist_highlights(p_artist text)
returns jsonb language sql stable security invoker set search_path = '' as $$
with scores as (
    select c.work_id, v.entity_type, avg(v.rating) as mean, count(*) as votes
    from public.catalog_provider_refs a
    join public.songbox_artist_credits c on c.artist_id=a.catalog_item_id
    join public.ratings v on v.catalog_item_id=c.work_id
    where a.provider='spotify' and a.entity_type='artist' and a.external_id=p_artist
    group by c.work_id, v.entity_type
), ranked as (
    select *, row_number() over(partition by entity_type order by mean desc,votes desc,work_id) as pos
    from scores
), winners as materialized (
    select * from ranked where pos <= case when entity_type='song' then 5 else 3 end
)
select coalesce(jsonb_agg(jsonb_build_object(
    'entityType',w.entity_type,'entityId',d.external_id,'name',d.name,'image',d.image,
    'averageRating',round(w.mean,2),'ratingCount',w.votes
) order by w.pos,w.entity_type),'[]'::jsonb)
from winners w join lateral (
    select x.external_id,x.name,x.image from public.catalog_display x
    where x.catalog_item_id=w.work_id and x.provider='spotify' and x.entity_type=w.entity_type
    order by x.external_id limit 1
) d on true
$$;
revoke all on function public.songbox_artist_highlights(text) from public,anon,authenticated;
grant execute on function public.songbox_artist_highlights(text) to service_role;
