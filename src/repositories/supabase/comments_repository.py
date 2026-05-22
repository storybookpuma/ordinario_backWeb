from datetime import datetime


class SupabaseCommentsRepository:
    comments_table = "comments"
    reactions_table = "comment_reactions"
    users_table = "app_users"

    def __init__(self, client):
        self.client = client

    def create(self, comment):
        payload = {
            "entity_type": comment["entity_type"],
            "entity_id": str(comment["entity_id"]),
            "user_id": str(comment["user_id"]),
            "comment_text": comment["comment_text"],
            "name": comment.get("name"),
            "image": comment.get("image"),
            "artist": comment.get("artist"),
        }
        if comment.get("parent_id"):
            payload["parent_id"] = comment["parent_id"]
        row = self.client.insert_one(self.comments_table, payload)
        return self._to_app_comment(row)

    def find_by_id(self, comment_id):
        return self._to_app_comment(self.client.select_one(self.comments_table, id=str(comment_id)))

    def find_for_entity(self, comment_id, entity_type, entity_id):
        return self._to_app_comment(self.client.select_one(
            self.comments_table,
            id=str(comment_id),
            entity_type=entity_type,
            entity_id=str(entity_id),
        ))

    def delete_by_id(self, comment_id):
        return self.client.delete(self.comments_table, id=str(comment_id))

    def _exclude_users_filter(self, excluded_user_ids):
        ids = [str(user_id) for user_id in (excluded_user_ids or []) if user_id]
        if not ids:
            return None
        return {"user_id": f"not.in.({','.join(ids)})"}

    def list_for_entity(self, entity_type, entity_id, skip, limit, excluded_user_ids=None):
        raw_filters = self._exclude_users_filter(excluded_user_ids)
        rows = self.client.select(
            self.comments_table,
            entity_type=entity_type,
            entity_id=str(entity_id),
            limit=limit,
            offset=skip,
            order="created_at.desc",
            parent_id="is.null",
            raw_filters=raw_filters,
        )
        return self._to_app_comments(rows)

    def list_for_entity_cursor(self, entity_type, entity_id, cursor=None, limit=10, excluded_user_ids=None):
        filters = {
            "entity_type": entity_type,
            "entity_id": str(entity_id),
            "parent_id": "is.null",
        }
        raw_filters = self._exclude_users_filter(excluded_user_ids)
        if cursor:
            filters["created_at_lt"] = cursor
        rows = self.client.select(
            self.comments_table,
            limit=limit,
            order="created_at.desc",
            raw_filters=raw_filters,
            **filters,
        )
        return self._to_app_comments(rows)

    def count_for_entity(self, entity_type, entity_id, excluded_user_ids=None):
        if excluded_user_ids:
            return len(self.client.select(
                self.comments_table,
                entity_type=entity_type,
                entity_id=str(entity_id),
                parent_id="is.null",
                columns="id",
                raw_filters=self._exclude_users_filter(excluded_user_ids),
            ))
        try:
            return int(self.client.rpc("entity_comment_count", {
                "p_entity_type": entity_type,
                "p_entity_id": str(entity_id),
            }) or 0)
        except Exception:
            return len(self.client.select(
                self.comments_table,
                entity_type=entity_type,
                entity_id=str(entity_id),
                parent_id="is.null",
                columns="id",
            ))

    def list_replies(self, parent_id, cursor=None, limit=10, excluded_user_ids=None):
        filters = {"parent_id": str(parent_id)}
        if cursor:
            filters["created_at_gt"] = cursor
        rows = self.client.select(
            self.comments_table,
            order="created_at.asc",
            limit=limit,
            raw_filters=self._exclude_users_filter(excluded_user_ids),
            **filters,
        )
        return self._to_app_comments(rows)

    def report(self, comment_id, reporter_id, reason=None):
        existing_report = self.client.select_one(
            "content_reports",
            reporter_id=str(reporter_id),
            content_type="comment",
            content_id=str(comment_id),
        )
        if existing_report:
            return existing_report
        return self.client.insert_one("content_reports", {
            "reporter_id": str(reporter_id),
            "content_type": "comment",
            "content_id": str(comment_id),
            "reason": reason,
        })

    def reply_counts(self, comment_ids):
        ids = [str(cid) for cid in comment_ids if cid]
        result = {cid: 0 for cid in ids}
        if not ids:
            return result
        rows = self.client.select(
            self.comments_table,
            parent_id_in=",".join(ids),
            columns="parent_id",
        )
        for row in rows:
            parent_id = str(row.get("parent_id"))
            result[parent_id] = result.get(parent_id, 0) + 1
        return result

    def update_reaction(self, comment_id, update_fields):
        add_fields = update_fields.get("$addToSet", {})
        pull_fields = update_fields.get("$pull", {})

        if add_fields.get("liked_by"):
            return self._set_reaction(comment_id, add_fields["liked_by"], "like")
        if pull_fields.get("liked_by"):
            return self._delete_reaction(comment_id, pull_fields["liked_by"])

        raise NotImplementedError(f"Unsupported comment reaction update: {update_fields}")

    def _set_reaction(self, comment_id, user_id, reaction):
        self._delete_reaction(comment_id, user_id)
        return self.client.insert_one(self.reactions_table, {
            "comment_id": str(comment_id),
            "user_id": str(user_id),
            "reaction": reaction,
        })

    def _delete_reaction(self, comment_id, user_id):
        return self.client.delete(
            self.reactions_table,
            comment_id=str(comment_id),
            user_id=str(user_id),
        )

    def _to_app_comment(self, comment):
        if not comment:
            return None

        user = self.client.select_one(self.users_table, id=comment["user_id"])
        reactions = self.client.select(self.reactions_table, comment_id=comment["id"])
        liked_by = [reaction["user_id"] for reaction in reactions if reaction["reaction"] == "like"]

        return {
            "_id": comment["id"],
            "entity_type": comment["entity_type"],
            "entity_id": comment["entity_id"],
            "user_id": comment["user_id"],
            "username": user.get("username", "") if user else "",
            "user_photo": user.get("profile_picture", "") if user else "",
            "user_email": user.get("email", "") if user else "",
            "comment_text": comment["comment_text"],
            "name": comment.get("name"),
            "image": comment.get("image"),
            "artist": comment.get("artist"),
            "timestamp": self._parse_timestamp(comment["created_at"]),
            "likes": len(liked_by),
            "liked_by": liked_by,
        }

    def _to_app_comments(self, comments):
        if not comments:
            return []

        user_ids = sorted({str(comment["user_id"]) for comment in comments if comment.get("user_id")})
        comment_ids = sorted({str(comment["id"]) for comment in comments if comment.get("id")})
        users = self.client.select(self.users_table, id_in=",".join(user_ids)) if user_ids else []
        reactions = self.client.select(self.reactions_table, comment_id_in=",".join(comment_ids)) if comment_ids else []
        users_by_id = {str(user["id"]): user for user in users}
        liked_by_by_comment = {}
        for reaction in reactions:
            if reaction.get("reaction") != "like":
                continue
            liked_by_by_comment.setdefault(str(reaction["comment_id"]), []).append(str(reaction["user_id"]))

        result = []
        for comment in comments:
            user = users_by_id.get(str(comment.get("user_id")))
            liked_by = liked_by_by_comment.get(str(comment.get("id")), [])
            result.append({
                "_id": comment["id"],
                "entity_type": comment["entity_type"],
                "entity_id": comment["entity_id"],
                "user_id": comment["user_id"],
                "username": user.get("username", "") if user else "",
                "user_photo": user.get("profile_picture", "") if user else "",
                "user_email": user.get("email", "") if user else "",
                "comment_text": comment["comment_text"],
                "name": comment.get("name"),
                "image": comment.get("image"),
                "artist": comment.get("artist"),
                "timestamp": self._parse_timestamp(comment["created_at"]),
                "likes": len(liked_by),
                "liked_by": liked_by,
            })
        return result

    def _parse_timestamp(self, value):
        if isinstance(value, datetime):
            return value
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
