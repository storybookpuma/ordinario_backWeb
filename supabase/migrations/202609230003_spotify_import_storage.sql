-- The worker downloads imports from a private bucket; files are removed after processing.
insert into storage.buckets (id, name, public)
values ('spotify-imports', 'spotify-imports', false)
on conflict (id) do update set public = false;
