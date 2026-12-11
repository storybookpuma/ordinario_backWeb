alter table public.comments
    add column review_title text,
    add constraint comments_review_title_check check (
        review_title is null or (
            parent_id is null
            and entity_type in ('song', 'album', 'artist')
            and char_length(review_title) between 1 and 80
        )
    );
