-- Serialize opposing social writes for the same pair in either direction.
create function public.enforce_social_block() returns trigger
language plpgsql set search_path = '' as $$
declare a uuid; b uuid;
begin
    if tg_table_name = 'follows' then a := new.follower_id; b := new.following_id;
    else a := new.blocker_id; b := new.blocked_id; end if;
    perform pg_advisory_xact_lock(hashtextextended(least(a,b)::text || greatest(a,b)::text, 0));
    if tg_table_name = 'follows' then
        if exists(select 1 from public.user_blocks where (blocker_id,blocked_id) in ((a,b),(b,a))) then
            raise exception using errcode = 'PT403', message = 'Seguimiento no disponible.';
        end if;
    else
        delete from public.follows where (follower_id,following_id) in ((a,b),(b,a));
    end if;
    return new;
end;
$$;
create trigger enforce_social_block before insert on public.follows
for each row execute function public.enforce_social_block();
create trigger remove_blocked_follows before insert on public.user_blocks
for each row execute function public.enforce_social_block();

delete from public.follows f using public.user_blocks b
where (f.follower_id,f.following_id) in ((b.blocker_id,b.blocked_id),(b.blocked_id,b.blocker_id));

create function public.report_songbox_profile(p_actor uuid,p_target uuid,p_reason text)
returns boolean language plpgsql set search_path = '' as $$
begin
    if p_actor=p_target or nullif(trim(p_reason),'') is null or length(p_reason)>120 then return false; end if;
    perform 1 from public.app_users where id=p_target for key share;
    if not found then return false; end if;
    insert into public.content_reports(reporter_id,content_type,content_id,author_id,entity_type,reason)
    values(p_actor,'profile',p_target::text,p_target,'profile',trim(p_reason))
    on conflict(reporter_id,content_type,content_id) do nothing;
    return true;
end;
$$;

create function public.pending_profile_reports(p_actor uuid)
returns table(id uuid, created_at timestamptz, reason text, username text, profile_picture text)
language sql stable set search_path = '' as $$
    select r.id,r.created_at,r.reason,u.username,u.profile_picture
    from public.content_reports r left join public.app_users u on r.content_id=u.id::text
    where exists(select 1 from public.review_moderators where user_id=p_actor)
    and r.content_type='profile' and r.status='open' and r.content_id<>p_actor::text
    and not exists(select 1 from public.content_reports own where own.content_type='profile'
                   and own.content_id=r.content_id and own.reporter_id=p_actor)
    order by r.created_at,r.id limit 30;
$$;
create function public.decide_profile_report(p_actor uuid,p_report uuid,p_decision text,p_note text)
returns jsonb language plpgsql set search_path = '' as $$
declare r public.content_reports;
begin
    if not exists(select 1 from public.review_moderators where user_id=p_actor) then return '{"error":"forbidden"}'; end if;
    select * into r from public.content_reports where id=p_report and content_type='profile' for update;
    if not found then return '{"error":"missing"}'; end if;
    if r.content_id=p_actor::text or exists(select 1 from public.content_reports own where own.content_type='profile'
       and own.content_id=r.content_id and own.reporter_id=p_actor) then return '{"error":"forbidden"}'; end if;
    if r.status<>'open' then return '{"error":"closed"}'; end if;
    if p_decision not in ('reviewed','dismissed') or nullif(trim(p_note),'') is null or length(p_note)>300 then return '{"error":"invalid"}'; end if;
    update public.content_reports set status=p_decision, resolved_at=now(), resolved_by=p_actor, decision_note=trim(p_note) where id=p_report;
    return jsonb_build_object('status',p_decision);
end;
$$;
revoke all on function public.report_songbox_profile(uuid,uuid,text), public.pending_profile_reports(uuid), public.decide_profile_report(uuid,uuid,text,text) from public,anon,authenticated;
grant execute on function public.report_songbox_profile(uuid,uuid,text), public.pending_profile_reports(uuid), public.decide_profile_report(uuid,uuid,text,text) to service_role;
