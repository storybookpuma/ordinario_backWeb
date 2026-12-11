create table public.review_moderators (
    user_id uuid primary key references public.app_users(id) on delete cascade
);
alter table public.review_moderators enable row level security;
revoke all on public.review_moderators from public, anon, authenticated;
grant select, insert, delete on public.review_moderators to service_role;

alter table public.content_reports
    add column author_id uuid references public.app_users(id) on delete set null,
    add column entity_type text,
    add column resolved_by uuid references public.app_users(id) on delete set null,
    add column resolved_at timestamptz,
    add column decision_note text;
update public.content_reports r set author_id = c.user_id, entity_type = c.entity_type
from public.comments c where r.content_type = 'comment' and r.content_id = c.id::text;
create index content_reports_pending_reviews on public.content_reports(created_at, id)
    where content_type = 'comment' and status = 'open';
create index content_reports_review_target on public.content_reports(content_id) where content_type = 'comment';

create function public.capture_report_target() returns trigger language plpgsql set search_path = '' as $$
begin
    if new.content_type = 'comment' then
        select user_id, entity_type into strict new.author_id, new.entity_type
        from public.comments where id = new.content_id::uuid for key share;
    end if;
    return new;
end;
$$;
create trigger capture_report_target before insert on public.content_reports
for each row execute function public.capture_report_target();

create function public.pending_review_reports(p_actor uuid)
returns table(id uuid, created_at timestamptz, reason text, review_title text, body text, entity_type text)
language sql stable set search_path = '' as $$
    select r.id, r.created_at, r.reason, c.review_title, c.comment_text, r.entity_type
    from public.content_reports r left join public.comments c on c.id = r.content_id::uuid
    where exists(select 1 from public.review_moderators where user_id = p_actor)
      and r.content_type = 'comment' and r.status = 'open'
      and r.author_id is distinct from p_actor
      and not exists(select 1 from public.content_reports own where own.content_type='comment'
                     and own.content_id=r.content_id and own.reporter_id=p_actor)
    order by r.created_at, r.id limit 30;
$$;

create function public.resolve_review_report(p_actor uuid, p_report uuid, p_decision text, p_note text)
returns jsonb language plpgsql set search_path = '' as $$
declare
    r public.content_reports;
    target public.comments;
    affected text[];
begin
    if not exists(select 1 from public.review_moderators where user_id = p_actor)
        then return '{"error":"forbidden"}'; end if;
    if p_decision not in ('dismissed','actioned') or nullif(trim(p_note),'') is null or length(p_note)>300
        then return '{"error":"invalid"}'; end if;
    select * into r from public.content_reports where id = p_report and content_type = 'comment';
    if not found then return '{"error":"missing"}'; end if;
    -- Lock the content before the report, including decisions on different reports of one post.
    select * into target from public.comments where id = r.content_id::uuid for update;
    select * into r from public.content_reports where id = p_report for update;
    if not found then return '{"error":"missing"}'; end if;
    if p_actor = r.author_id or exists(select 1 from public.content_reports own where own.content_type='comment'
        and own.content_id=r.content_id and own.reporter_id=p_actor) then return '{"error":"forbidden"}'; end if;
    if r.status <> 'open' then return '{"error":"closed"}'; end if;
    if p_decision = 'dismissed' then
        update public.content_reports set status=p_decision, resolved_by=p_actor, resolved_at=now(), decision_note=trim(p_note)
        where id=p_report;
    else
        if target.id is null then return '{"error":"unavailable"}'; end if;
        with recursive thread(id) as (
            select target.id union select c.id from public.comments c join thread t on c.parent_id=t.id
        ) select array_agg(id::text) into affected from thread;
        delete from public.notifications where metadata->>'commentId' = any(affected)
          or metadata->>'rootCommentId' = any(affected) or metadata->>'parentCommentId' = any(affected);
        update public.content_reports set status=p_decision, resolved_by=p_actor, resolved_at=now(), decision_note=trim(p_note)
        where content_type='comment' and content_id=any(affected) and status='open';
        delete from public.comments where id=target.id;
    end if;
    return jsonb_build_object('status',p_decision,'entityType',target.entity_type,'entityId',target.entity_id);
end;
$$;
revoke all on function public.pending_review_reports(uuid), public.resolve_review_report(uuid,uuid,text,text) from public,anon,authenticated;
grant execute on function public.pending_review_reports(uuid), public.resolve_review_report(uuid,uuid,text,text) to service_role;
