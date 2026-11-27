-- Only the local development database uses this seed file.
grant usage on schema public to service_role;
grant select, insert, update, delete on all tables in schema public to service_role;

insert into storage.buckets (id, name, public)
values ('profile-pictures', 'profile-pictures', true)
on conflict (id) do update set public = excluded.public;

insert into public.music_entities (entity_type, spotify_id, name, artist, album)
values
  ('artist', 'songbox-local-artist', 'Artista de prueba', null, null),
  ('album', 'songbox-local-album', 'Álbum de prueba', 'Artista de prueba', null),
  ('song', 'songbox-local-track', 'Canción de prueba', 'Artista de prueba', 'Álbum de prueba')
on conflict (entity_type, spotify_id) do nothing;
