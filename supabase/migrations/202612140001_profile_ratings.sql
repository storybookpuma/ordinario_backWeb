-- Private SongBox votes only. Aggregate before the REST row limit applies.
create or replace function public.songbox_profile_ratings(p_user_id uuid)
returns jsonb language sql stable security invoker set search_path = '' as $$
    with buckets as (
        select rating, count(*) as votes
        from public.ratings
        where user_id = p_user_id and rating between 1 and 10
        group by rating
    ), scored_favorites as (
        select r.entity_type || ':' || r.entity_id as key, r.rating
        from public.favorites f
        join public.ratings r using (user_id, entity_type, entity_id)
        where f.user_id = p_user_id and r.rating between 1 and 10
    )
    select jsonb_build_object(
        'distribution', coalesce((select jsonb_object_agg(rating, votes) from buckets), '{}'::jsonb),
        'favoriteRatings', coalesce((select jsonb_object_agg(key, rating) from scored_favorites), '{}'::jsonb)
    );
$$;

revoke all on function public.songbox_profile_ratings(uuid) from public, anon, authenticated;
grant execute on function public.songbox_profile_ratings(uuid) to service_role;
