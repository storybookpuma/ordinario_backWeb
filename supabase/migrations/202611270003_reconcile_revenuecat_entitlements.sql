-- Apply one RevenueCat subscriber snapshot and its delivery receipt atomically.
alter table public.app_users add column if not exists revenuecat_snapshot_ms bigint;
alter table public.subscription_events add column if not exists reconciled_at timestamptz;

create function public.reconcile_revenuecat_entitlement(
  p_user_id uuid, p_snapshot_ms bigint, p_active boolean, p_expires_at timestamptz,
  p_source text, p_started_at timestamptz, p_event jsonb
) returns jsonb
language plpgsql set search_path = '' as $$
declare
  account public.app_users%rowtype;
  prior public.subscription_events%rowtype;
  delivery_id text := p_event->>'id';
  outcome text := 'applied';
begin
  if p_snapshot_ms is null or p_snapshot_ms <= 0 or p_active is null
     or p_source is null or p_source not in ('app_store', 'play_store', 'revenuecat') then
    raise exception 'Invalid RevenueCat snapshot';
  end if;

  select * into account from public.app_users where id = p_user_id for update;
  if not found then return null; end if;

  if p_event is not null then
    if delivery_id is null or delivery_id = '' or p_event->>'occurred_at' is null then
      raise exception 'Invalid RevenueCat delivery';
    end if;
    insert into public.subscription_events(
      user_id, store, event_type, product_id, transaction_id, original_transaction_id,
      revenuecat_event_id, payload, occurred_at
    ) values (
      p_user_id, coalesce(p_event->>'store', 'unknown'), lower(p_event->>'type'),
      p_event->>'product_id', p_event->>'transaction_id', p_event->>'original_transaction_id',
      delivery_id, p_event, (p_event->>'occurred_at')::timestamptz
    ) on conflict (revenuecat_event_id) do nothing;
    select * into prior from public.subscription_events
      where revenuecat_event_id = delivery_id for update;
    if prior.user_id <> p_user_id or prior.reconciled_at is not null then
      outcome := 'duplicate';
    end if;
  end if;

  if outcome = 'applied' and account.revenuecat_snapshot_ms is not null
     and p_snapshot_ms <= account.revenuecat_snapshot_ms then
    outcome := 'stale_snapshot';
  end if;

  if outcome = 'applied' then
    if account.plan = 'plus' and account.plus_source = 'manual'
       and (account.plus_expires_at is null or account.plus_expires_at > transaction_timestamp()) then
      outcome := 'manual_preserved';
      update public.app_users set revenuecat_snapshot_ms = p_snapshot_ms where id = p_user_id;
    else
      update public.app_users
      set plan = case when p_active then 'plus' else 'free' end,
          plus_expires_at = case when p_active then p_expires_at else null end,
          plus_started_at = case when p_active then coalesce(p_started_at, account.plus_started_at) else null end,
          plus_source = case when p_active then p_source else null end,
          revenuecat_snapshot_ms = p_snapshot_ms
      where id = p_user_id returning * into account;
    end if;
  end if;

  if delivery_id is not null and outcome <> 'duplicate' then
    update public.subscription_events set reconciled_at = transaction_timestamp()
      where revenuecat_event_id = delivery_id;
  end if;
  return jsonb_build_object(
    'outcome', outcome, 'plan', account.plan, 'plus_expires_at', account.plus_expires_at,
    'plus_started_at', account.plus_started_at, 'plus_source', account.plus_source
  );
end;
$$;
revoke execute on function public.reconcile_revenuecat_entitlement(uuid,bigint,boolean,timestamptz,text,timestamptz,jsonb)
  from public, anon, authenticated;
grant execute on function public.reconcile_revenuecat_entitlement(uuid,bigint,boolean,timestamptz,text,timestamptz,jsonb)
  to service_role;
