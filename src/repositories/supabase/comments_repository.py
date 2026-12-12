from datetime import datetime

from ...utils.timestamp_cursor import timestamp_cursor_filters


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
        if comment.get("review_title"):
            payload["review_title"] = comment["review_title"]
        row = self.client.insert_one(self.comments_table, payload)
        if not row:
            return None
        # The route already resolved the author. At insertion the new comment
        # has no reactions, so do not fetch the user and the reaction list again.
        return self._serialize(row, {
            "username": comment["username"],
            "profile_picture": comment.get("user_photo", ""),
        }, [])

    def find_by_id(self, comment_id):
        row = self.client.select_one(self.comments_table, id=str(comment_id))
        if not row:
            return None
        return self._to_app_comments([row])[0]

    def find_for_entity(self, comment_id, entity_type, entity_id, *, root_only=False, include_parent=False):
        filters = {"id": str(comment_id), "entity_type": entity_type, "entity_id": str(entity_id)}
        if root_only:
            filters["parent_id"] = "is.null"
        row = self.client.select_one(self.comments_table, **filters)
        if not row:
            return None
        result = self._to_app_comments([row])[0]
        if include_parent:
            result["parent_id"] = row.get("parent_id")
        return result

    def set_review_title(self, comment_id, entity_type, entity_id, user_id, title):
        filters = {
            "id": str(comment_id), "entity_type": entity_type, "entity_id": str(entity_id),
            "user_id": str(user_id), "parent_id": "is.null",
        }
        return bool(self.client.update(self.comments_table, filters, {"review_title": title}))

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
            order="created_at.desc,id.desc",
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
        raw_filters = {
            **(self._exclude_users_filter(excluded_user_ids) or {}),
            **timestamp_cursor_filters(cursor, "created_at"),
        }
        rows = self.client.select(
            self.comments_table,
            limit=limit,
            order="created_at.desc,id.desc",
            raw_filters=raw_filters,
            **filters,
        )
        return self._to_app_comments(rows)

    def count_for_entity(self, entity_type, entity_id, excluded_user_ids=None):
        if not excluded_user_ids:
            try:
                return int(self.client.rpc("entity_comment_count", {
                    "p_entity_type": entity_type,
                    "p_entity_id": str(entity_id),
                }) or 0)
            except Exception:
                pass
        return self.client.count_exact(
            self.comments_table,
            entity_type=entity_type,
            entity_id=str(entity_id),
            parent_id="is.null",
            raw_filters=self._exclude_users_filter(excluded_user_ids),
        )

    def list_replies(self, parent_id, cursor=None, limit=10, excluded_user_ids=None):
        filters = {
            **(self._exclude_users_filter(excluded_user_ids) or {}),
            **timestamp_cursor_filters(cursor, "created_at", ascending=True),
        }
        rows = self.client.select(
            self.comments_table,
            parent_id=str(parent_id),
            order="created_at.asc,id.asc",
            limit=limit,
            raw_filters=filters,
        )
        return self._to_app_comments(rows)

    def report(self, comment_id, reporter_id, reason=None):
        self.client.upsert_many("content_reports", [{
            "reporter_id": str(reporter_id), "content_type": "comment",
            "content_id": str(comment_id), "reason": reason,
        }], on_conflict="reporter_id,content_type,content_id", ignore_duplicates=True)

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

    def set_like(self, comment_id, user_id, liked):
        filters = {"comment_id": str(comment_id), "user_id": str(user_id)}
        if not liked:
            return bool(self.client.delete(self.reactions_table, returning=True, reaction="like", **filters))

        inserted = self.client.upsert_many(
            self.reactions_table,
            [{**filters, "reaction": "like"}],
            on_conflict="comment_id,user_id",
            returning=True,
            ignore_duplicates=True,
        )
        if inserted:
            return True
        # Older data can contain a dislike in the same unique slot.
        return bool(self.client.update(self.reactions_table, {**filters, "reaction": "dislike"}, {"reaction": "like"}))

    def _to_app_comments(self, comments):
        if not comments:
            return []

        user_ids = sorted({str(comment["user_id"]) for comment in comments if comment.get("user_id")})
        comment_ids = sorted({str(comment["id"]) for comment in comments if comment.get("id")})
        users = self.client.select(
            self.users_table, columns="id,username,profile_picture", id_in=",".join(user_ids),
        ) if user_ids else []
        reactions = self.client.select(
            self.reactions_table, columns="comment_id,user_id,reaction", comment_id_in=",".join(comment_ids),
        ) if comment_ids else []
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
            result.append(self._serialize(comment, user, liked_by))
        return result

    def _serialize(self, comment, user, liked_by):
        return {
            "_id": comment["id"],
            "entity_type": comment["entity_type"],
            "entity_id": comment["entity_id"],
            "user_id": comment["user_id"],
            "username": user.get("username", "") if user else "",
            "user_photo": user.get("profile_picture", "") if user else "",
            "comment_text": comment["comment_text"],
            "review_title": comment.get("review_title"),
            "name": comment.get("name"),
            "image": comment.get("image"),
            "artist": comment.get("artist"),
            "timestamp": self._parse_timestamp(comment["created_at"]),
            "likes": len(liked_by),
            "liked_by": liked_by,
        }

    def _parse_timestamp(self, value):
        if isinstance(value, datetime):
            return value
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
