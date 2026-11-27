from datetime import datetime, timezone


class SupabaseNotificationsRepository:
    table = "notifications"

    def __init__(self, client):
        self.client = client

    def create(self, recipient_id, actor_id, notification_type, entity_type=None, entity_id=None, metadata=None):
        if not recipient_id or not actor_id or str(recipient_id) == str(actor_id):
            return None
        metadata = metadata or {}
        existing = self.client.select_one(
            self.table,
            recipient_id=str(recipient_id),
            actor_id=str(actor_id),
            type=notification_type,
            entity_type=entity_type,
            entity_id=str(entity_id) if entity_id else None,
            raw_filters={"metadata->>commentId": f"eq.{metadata.get('commentId')}"} if metadata.get("commentId") else None,
        )
        if existing and not existing.get("read_at"):
            return existing
        return self.client.insert_one(self.table, {
            "recipient_id": str(recipient_id),
            "actor_id": str(actor_id),
            "type": notification_type,
            "entity_type": entity_type,
            "entity_id": str(entity_id) if entity_id else None,
            "metadata": metadata,
        })

    def list_for_user(self, user_id, *, cursor=None, limit=20):
        filters = {"recipient_id": str(user_id)}
        if cursor:
            filters["created_at_lt"] = cursor
        rows = self.client.select(
            self.table,
            limit=limit,
            order="created_at.desc",
            **filters,
        )
        return [self._to_app_notification(row) for row in rows]

    def unread_count(self, user_id):
        return self.client.count(self.table, recipient_id=str(user_id), read_at="is.null")

    def mark_read(self, user_id, notification_id=None):
        filters = {"recipient_id": str(user_id), "read_at": "is.null"}
        if notification_id:
            filters["id"] = str(notification_id)
        return self.client.update(self.table, filters, {"read_at": datetime.now(timezone.utc).isoformat()})

    def _to_app_notification(self, row):
        actor = self.client.select_one("app_users", id=row.get("actor_id")) if row.get("actor_id") else None
        return {
            "id": row.get("id"),
            "type": row.get("type"),
            "entityType": row.get("entity_type"),
            "entityId": row.get("entity_id"),
            "metadata": row.get("metadata") or {},
            "readAt": row.get("read_at"),
            "createdAt": row.get("created_at"),
            "actor": {
                "id": actor.get("id") if actor else row.get("actor_id"),
                "username": actor.get("username", "Usuario") if actor else "Usuario",
                "profile_picture": actor.get("profile_picture", "") if actor else "",
            },
        }
