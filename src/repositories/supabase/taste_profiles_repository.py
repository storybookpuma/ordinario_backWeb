class SupabaseTasteProfilesRepository:
    table = "taste_profiles"

    def __init__(self, client):
        self.client = client

    def get_for_user(self, user_id):
        return self.client.select_one(self.table, user_id=str(user_id))

    def upsert_for_user(self, user_id, profile):
        payload = {"user_id": str(user_id), **profile}
        existing = self.get_for_user(user_id)
        if existing:
            rows = self.client.update(self.table, {"user_id": str(user_id)}, payload)
            return rows[0] if rows else existing
        return self.client.insert_one(self.table, payload)
