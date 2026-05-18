-- Performance indexes for frequently queried columns
-- Reduces first-load latency on cache-miss queries

-- app_users: email lookup is the most frequent query across all endpoints
create index if not exists idx_app_users_email
  on public.app_users(email);

-- music_signals: queries by user + signal_type + source with time ordering
create index if not exists idx_music_signals_user_type_source
  on public.music_signals(user_id, signal_type, source, occurred_at desc);

-- comments: queries by entity with pagination (created_at desc)
create index if not exists idx_comments_entity_created
  on public.comments(entity_type, entity_id, created_at desc);

-- ratings: queries by entity + user for duplicate checks and user rating lookup
create index if not exists idx_ratings_entity_user
  on public.ratings(entity_type, entity_id, user_id);

-- favorites: queries by user + entity_type with time ordering
create index if not exists idx_favorites_user_type
  on public.favorites(user_id, entity_type, created_at desc);

-- spotify_import_batches: queries by user for latest import lookup
create index if not exists idx_spotify_import_batches_user
  on public.spotify_import_batches(user_id, completed_at desc);
