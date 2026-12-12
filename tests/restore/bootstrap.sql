-- Only the Supabase dependencies referenced by the migrations. Never run on a hosted DB.
do $$
begin
    if current_database() <> 'songbox_rehearsal'
       or current_setting('songbox.restore_drill', true) is distinct from 'on' then
        raise exception 'Run with python -m scripts.rehearse_restore';
    end if;
end $$;
create schema storage;
create table storage.buckets (id text primary key, name text not null, public boolean not null);
alter default privileges in schema public
    grant select, insert, update, delete on tables to anon, authenticated, service_role;
