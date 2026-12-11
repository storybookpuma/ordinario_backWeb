class SupabaseProfileJournalRepository:
    pins_table = "profile_featured_reviews"

    def __init__(self, client):
        self.client = client

    def list_page(self, user_id, kind, limit, *, cursor=None, review_id=None, own_activity_only=False):
        timestamp, row_id, event_kind = cursor or (None, None, None)
        rpc = "profile_own_music_journal_page" if own_activity_only else "profile_music_journal_page"
        return self.client.rpc(rpc, {
            "p_user_id": str(user_id),
            "p_kind": kind,
            "p_limit": limit,
            "p_before_time": timestamp,
            "p_before_id": row_id,
            "p_before_kind": event_kind,
            "p_review_id": review_id,
        }) or []

    def featured_id(self, user_id):
        row = self.client.select_one(self.pins_table, user_id=str(user_id))
        return row["comment_id"] if row else None

    def set_featured(self, user_id, review_id):
        return self.client.rpc("set_profile_featured_review", {
            "p_user_id": str(user_id),
            "p_comment_id": review_id,
        })

    def clear_featured(self, user_id):
        self.client.delete(self.pins_table, user_id=str(user_id))
