-- Stable internal identity for user activity. Existing API paths keep their Spotify aliases.
create table public.catalog_items (
    id uuid primary key default gen_random_uuid(),
    entity_type text not null check (entity_type in ('song', 'album', 'artist')),
    created_at timestamptz not null default now(),
    unique (id, entity_type)
);

create table public.catalog_provider_refs (
    provider text not null check (provider <> ''),
    entity_type text not null,
    external_id text not null check (btrim(external_id) <> ''),
    catalog_item_id uuid not null,
    primary key (provider, entity_type, external_id),
    foreign key (catalog_item_id, entity_type)
        references public.catalog_items (id, entity_type)
);

alter table public.catalog_items enable row level security;
alter table public.catalog_provider_refs enable row level security;
revoke all on public.catalog_items, public.catalog_provider_refs from public, anon, authenticated;
grant select, insert on public.catalog_items, public.catalog_provider_refs to service_role;

create function public.resolve_catalog_ref(p_provider text, p_kind text, p_external_id text)
returns uuid
language plpgsql volatile security invoker set search_path = ''
as $$
declare result_id uuid;
begin
    if p_provider is null or p_provider = '' or p_kind is null
       or p_kind not in ('song', 'album', 'artist')
       or p_external_id is null or btrim(p_external_id) = '' then
        return null;
    end if;

    select r.catalog_item_id into result_id
    from public.catalog_provider_refs r
    where r.provider = p_provider and r.entity_type = p_kind and r.external_id = p_external_id;
    if result_id is not null then
        return result_id;
    end if;

    -- Only first writers serialize. Recheck after taking the per-reference lock.
    perform pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended(
        pg_catalog.jsonb_build_array(p_provider, p_kind, p_external_id)::text, 0));
    select r.catalog_item_id into result_id
    from public.catalog_provider_refs r
    where r.provider = p_provider and r.entity_type = p_kind and r.external_id = p_external_id;
    if result_id is null then
        insert into public.catalog_items(entity_type) values (p_kind) returning id into result_id;
        insert into public.catalog_provider_refs(provider, entity_type, external_id, catalog_item_id)
        values (p_provider, p_kind, p_external_id, result_id);
    end if;
    return result_id;
end;
$$;

create function public.sync_activity_catalog_item()
returns trigger
language plpgsql security invoker set search_path = ''
as $$
begin
    -- Current clients still send the Spotify ID. Profile comments are not musical entities.
    new.catalog_item_id := public.resolve_catalog_ref('spotify', new.entity_type, new.entity_id);
    return new;
end;
$$;

revoke all on function public.resolve_catalog_ref(text, text, text),
    public.sync_activity_catalog_item() from public, anon, authenticated;
grant execute on function public.resolve_catalog_ref(text, text, text),
    public.sync_activity_catalog_item() to service_role;

do $$
declare t text;
begin
    foreach t in array array['favorites','ratings','comments','reviews'] loop
        execute format('alter table public.%I add column catalog_item_id uuid', t);
        execute format(
            'alter table public.%I add foreign key (catalog_item_id, entity_type) references public.catalog_items(id, entity_type)', t);
        execute format('create index %I on public.%I(catalog_item_id) where catalog_item_id is not null',
            'idx_' || t || '_catalog_item', t);
        execute format(
            'create trigger sync_catalog_item before insert or update of entity_type, entity_id, catalog_item_id on public.%I
             for each row execute function public.sync_activity_catalog_item()', t);
        -- The existing request and response IDs stay unchanged in this additive migration.
        execute format(
            'update public.%I set catalog_item_id = null where entity_type in (''song'',''album'',''artist'') and btrim(entity_id) <> ''''', t);
    end loop;
end;
$$;
