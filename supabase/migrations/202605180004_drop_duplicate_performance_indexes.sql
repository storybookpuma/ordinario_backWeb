-- Drop indexes duplicated by existing unique/composite indexes.

drop index if exists public.idx_app_users_email;
drop index if exists public.idx_comments_entity_created;
