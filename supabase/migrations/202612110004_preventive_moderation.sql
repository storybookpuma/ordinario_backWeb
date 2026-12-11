alter table public.app_users add column posting_suspended_until timestamptz;
create index comments_author_recent on public.comments(user_id, created_at desc);
create index reviews_author_recent on public.reviews(user_id, created_at desc);

create table public.posting_strikes (
    content_id uuid primary key,
    author_id uuid not null references public.app_users(id) on delete cascade,
    moderator_id uuid references public.app_users(id) on delete set null,
    decided_at timestamptz not null default now()
);
create index posting_strikes_author_time on public.posting_strikes(author_id, decided_at desc);
alter table public.posting_strikes enable row level security;
revoke all on public.posting_strikes from public, anon, authenticated;
grant select, insert on public.posting_strikes to service_role;

create function public.check_posting_access() returns trigger
language plpgsql set search_path = '' as $$
declare until_time timestamptz;
begin
    select posting_suspended_until into until_time from public.app_users
    where id = new.user_id for no key update;
    if until_time > now() then
        raise exception using errcode = 'PT403', message = 'posting_suspended';
    end if;
    if tg_op = 'INSERT' and tg_table_name = 'reviews' then
        if (select count(*) from public.reviews where user_id = new.user_id
            and created_at > now() - interval '1 minute'
            and lower(trim(review_text)) = lower(trim(new.review_text))) >= 2 then
            raise exception using errcode = 'PT429', message = 'repeated_post';
        end if;
    elsif tg_op = 'INSERT' and tg_table_name = 'comments' then
        if (select count(*) from public.comments where user_id = new.user_id
            and created_at > now() - interval '1 minute'
            and lower(trim(comment_text)) = lower(trim(new.comment_text))) >= 2 then
            raise exception using errcode = 'PT429', message = 'repeated_post';
        end if;
    end if;
    return new;
end;
$$;
create trigger check_comment_access before insert or update of review_title, comment_text on public.comments
for each row execute function public.check_posting_access();
create trigger check_review_access before insert or update of review_text on public.reviews
for each row execute function public.check_posting_access();

create or replace function public.resolve_review_report(p_actor uuid, p_report uuid, p_decision text, p_note text)
returns jsonb language plpgsql set search_path = '' as $$
declare
    r public.content_reports;
    target public.comments;
    affected text[];
    strikes integer;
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
        perform 1 from public.app_users where id=target.user_id for no key update;
        insert into public.posting_strikes(content_id, author_id, moderator_id)
        values(target.id, target.user_id, p_actor);
        select count(*) into strikes from public.posting_strikes
        where author_id=target.user_id and decided_at > now() - interval '30 days';
        if strikes >= 2 then
            update public.app_users set posting_suspended_until = greatest(posting_suspended_until,
                now() + case when strikes = 2 then interval '24 hours' else interval '7 days' end)
            where id=target.user_id;
        end if;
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
