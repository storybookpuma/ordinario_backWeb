from datetime import datetime


class SupabaseUsersRepository:
    table = "app_users"
    follows_table = "follows"
    blocks_table = "user_blocks"

    def __init__(self, client):
        self.client = client

    def profile_overlap(self, viewer_id, target_id):
        return self.client.rpc("songbox_profile_overlap", {
            "p_viewer": str(viewer_id), "p_target": str(target_id),
        })

    def badge_progress(self, user_id):
        return self.client.rpc("songbox_badge_progress", {"p_user_id": str(user_id)})

    @staticmethod
    def _is_email(identity):
        return "@" in str(identity)

    def session_subject_since(self, identity):
        filters = {"email": identity} if self._is_email(identity) else {"id": identity}
        row = self.client.select_one(self.table, columns="id,created_at,password_changed_at", **filters)
        if not row:
            return None
        if row.get("password_changed_at"):
            return datetime.fromisoformat(row["password_changed_at"].replace("Z", "+00:00")).timestamp()
        if self._is_email(identity) and row.get("created_at"):
            return datetime.fromisoformat(row["created_at"].replace("Z", "+00:00")).timestamp()
        return 0

    def find_by_email(self, email):
        return self._to_app_user(self.client.select_one(self.table, email=email))

    def find_basic_by_email(self, email):
        return self._to_basic_user(self.client.select_one(self.table, email=email))

    def find_session_by_email(self, email):
        user = self.client.select_one(self.table, email=email)
        if not user:
            return None
        session_user = self._to_basic_user(user)
        session_user["following"] = self._following_for_user(user["id"])
        return session_user

    def find_basic_by_id(self, user_id):
        return self._to_basic_user(self.client.select_one(self.table, id=str(user_id)))

    def find_session_by_id(self, user_id):
        user = self.client.select_one(self.table, id=str(user_id))
        if not user:
            return None
        session_user = self._to_basic_user(user)
        session_user["following"] = self._following_for_user(user["id"])
        return session_user

    def find_by_identity(self, identity):
        if self._is_email(identity):
            return self.find_by_email(identity)
        return self.find_by_id(identity)

    def clear_spotify_data(self, user_id, *, imports_only):
        return self.client.rpc("clear_spotify_data", {
            "p_user_id": str(user_id), "p_imports_only": imports_only,
        })

    def accept_community_rules(self, user_id, version):
        return self.client.rpc("accept_community_rules", {"p_user_id": str(user_id), "p_version": version})

    def find_basic_by_identity(self, identity):
        if self._is_email(identity):
            return self.find_basic_by_email(identity)
        return self.find_basic_by_id(identity)

    def find_session_by_identity(self, identity):
        if self._is_email(identity):
            return self.find_session_by_email(identity)
        return self.find_session_by_id(identity)

    def find_by_username(self, username, include_social=True):
        return self._to_app_user(self.client.select_one(self.table, username=username), include_social=include_social)

    def find_by_id(self, user_id, include_social=True):
        return self._to_app_user(self.client.select_one(self.table, id=user_id), include_social=include_social)

    def get_profile_entity_id(self, user_id):
        row = self.client.select_one(self.table, id=str(user_id), columns="id")
        return str(user_id) if row else None

    def search_profiles(self, query, limit, offset=0):
        users = self.client.select(
            self.table,
            columns="id,username,profile_picture,plan",
            username_ilike=f"%{query}%",
            limit=limit,
            offset=offset,
            order="username.asc",
        )
        return self._with_social_counts([self._to_app_user(user, include_social=False) for user in users])

    def create(self, user):
        payload = {
            "username": user["username"],
            "email": user["email"],
            "password_hash": user["password"],
        }
        if user.get("profile_picture"):
            payload["profile_picture"] = user["profile_picture"]
        created_user = self.client.insert_one(self.table, payload)
        return InsertOneResult(created_user["id"] if created_user else None)

    def update_by_email(self, email, update):
        payload = self._update_to_payload(update)
        return self.client.update(self.table, {"email": email}, payload)

    def update_by_id(self, user_id, update):
        payload = self._update_to_payload(update)
        return self.client.update(self.table, {"id": str(user_id)}, payload)

    def add_to_set_by_id(self, user_id, field, value):
        if field == "following":
            return self._follow(user_id, value)
        if field == "followers":
            return self._follow(value, user_id)

        raise NotImplementedError(f"Unsupported add_to_set field for Supabase users: {field}")

    def pull_by_id(self, user_id, field, value):
        if field == "following":
            return self._unfollow(user_id, value)
        if field == "followers":
            return self._unfollow(value, user_id)

        raise NotImplementedError(f"Unsupported pull field for Supabase users: {field}")

    def find_many_by_ids(self, user_ids):
        ids = [str(user_id) for user_id in user_ids if user_id]
        if not ids:
            return []
        rows = self.client.select(self.table, id_in=",".join(ids), columns="id,username,profile_picture,plan")
        return [self._to_public_user(user) for user in rows]

    @staticmethod
    def _to_public_user(user):
        return {
            "_id": user["id"], "id": user["id"],
            "username": user.get("username"),
            "profile_picture": user.get("profile_picture") or "",
            "plan": user.get("plan") or "free",
        }

    def recent_active_sessions(self, limit=25):
        rows = self.client.select(
            self.table,
            columns="id,email,username,profile_picture,spotify_access_token,spotify_refresh_token,spotify_token_expires_at,plan,plus_expires_at,plus_started_at,plus_source,last_spotify_sync_at,last_taste_profile_computed_at",
            order="updated_at.desc",
            limit=limit,
        )
        return [self._to_basic_user(user) for user in rows]

    def discover_profiles(self, limit=100):
        rows = self.client.select(
            self.table,
            columns="id,email,username,profile_picture,plan,plus_expires_at,plus_started_at,plus_source,last_spotify_sync_at,last_taste_profile_computed_at,updated_at",
            order="updated_at.desc",
            limit=limit,
        )
        return self._with_social_counts([self._to_app_user(user, include_social=False) for user in rows])

    def similarity_suggestions(self, user_id, limit=10, excluded_ids=None):
        excluded_ids = set(str(item) for item in (excluded_ids or set()))
        rows = self.client.select(
            "user_similarity_edges",
            user_id=str(user_id),
            order="score.desc,neighbor_id.asc",
            limit=max(limit * 3, limit),
        )
        filtered_rows = []
        neighbor_ids = []
        for row in rows:
            neighbor_id = str(row.get("neighbor_id") or "")
            if not neighbor_id or neighbor_id in excluded_ids:
                continue
            filtered_rows.append(row)
            neighbor_ids.append(neighbor_id)
            if len(filtered_rows) >= limit:
                break

        users_by_id = {
            str(user.get("id") or user.get("_id")): user
            for user in self._with_social_counts(self.find_many_by_ids(neighbor_ids))
        }
        suggestions = []
        for row in filtered_rows:
            neighbor_id = str(row.get("neighbor_id") or "")
            user = users_by_id.get(neighbor_id)
            if not user:
                continue
            suggestions.append({"user": user, "edge": row})
        return suggestions

    def _social_counts(self, ids):
        return {
            str(row["user_id"]): {
                "followers": int(row.get("follower_count") or 0),
                "following": int(row.get("following_count") or 0),
            }
            for row in self.client.rpc("profile_social_counts", {"p_user_ids": ids})
        }

    def social_counts_for(self, user_id):
        key = str(user_id)
        return self._social_counts([key]).get(key, {"followers": 0, "following": 0})

    def _with_social_counts(self, users):
        ids = [str(user.get("_id") or user.get("id")) for user in users]
        if not ids:
            return users
        counts = self._social_counts(ids)
        for user, user_id in zip(users, ids, strict=True):
            summary = counts.get(user_id) or {}
            user["followerCount"] = summary.get("followers", 0)
            user["followingCount"] = summary.get("following", 0)
        return users

    def upsert_similarity_edges(self, user_id, edges):
        payloads = []
        for edge in edges:
            neighbor_id = edge.get("neighbor_id")
            if not neighbor_id or str(neighbor_id) == str(user_id):
                continue
            payloads.append({
                "user_id": str(user_id),
                "neighbor_id": str(neighbor_id),
                "score": edge.get("score", 0),
                "shared_favorites_count": edge.get("shared_favorites_count", 0),
                "reason": edge.get("reason"),
            })
        if not payloads:
            return []
        return self.client.upsert_many("user_similarity_edges", payloads, on_conflict="user_id,neighbor_id", returning=False)

    def _to_app_user(self, user, include_social=True):
        if not user:
            return None

        user_id = user["id"]

        return {
            "_id": user["id"],
            "username": user.get("username"),
            "email": user.get("email"),
            "password": user.get("password_hash"),
            "community_rules_version": user.get("community_rules_version"),
            "profile_picture": user.get("profile_picture", ""),
            "favorites": [],
            "followers": self.list_follower_ids(user_id) if include_social else [],
            "following": self._following_for_user(user_id) if include_social else [],
            "spotify_access_token": user.get("spotify_access_token"),
            "spotify_refresh_token": user.get("spotify_refresh_token"),
            "spotify_token_expires_at": user.get("spotify_token_expires_at"),
            "plan": user.get("plan", "free"),
            "plus_expires_at": user.get("plus_expires_at"),
            "plus_started_at": user.get("plus_started_at"),
            "plus_source": user.get("plus_source"),
            "last_spotify_sync_at": user.get("last_spotify_sync_at"),
            "last_taste_profile_computed_at": user.get("last_taste_profile_computed_at"),
        }

    def _to_basic_user(self, user):
        if not user:
            return None
        return {
            "_id": user["id"],
            "id": user["id"],
            "community_rules_version": user.get("community_rules_version"),
            "username": user.get("username"),
            "email": user.get("email"),
            "profile_picture": user.get("profile_picture", ""),
            "spotify_access_token": user.get("spotify_access_token"),
            "spotify_refresh_token": user.get("spotify_refresh_token"),
            "spotify_token_expires_at": user.get("spotify_token_expires_at"),
            "plan": user.get("plan", "free"),
            "plus_expires_at": user.get("plus_expires_at"),
            "plus_started_at": user.get("plus_started_at"),
            "plus_source": user.get("plus_source"),
            "last_spotify_sync_at": user.get("last_spotify_sync_at"),
            "last_taste_profile_computed_at": user.get("last_taste_profile_computed_at"),
            "favorites": [],
            "followers": [],
            "following": [],
        }

    def _follow(self, follower_id, following_id):
        existing_follow = self.client.select_one(
            self.follows_table,
            follower_id=str(follower_id),
            following_id=str(following_id),
        )
        if existing_follow:
            return existing_follow

        return self.client.insert_one(self.follows_table, {
            "follower_id": str(follower_id),
            "following_id": str(following_id),
        })

    def _unfollow(self, follower_id, following_id):
        return self.client.delete(
            self.follows_table,
            follower_id=str(follower_id),
            following_id=str(following_id),
        )

    def block_user(self, blocker_id, blocked_id):
        return self.client.upsert_many(self.blocks_table, [{
            "blocker_id": str(blocker_id), "blocked_id": str(blocked_id),
        }], on_conflict="blocker_id,blocked_id", ignore_duplicates=True)

    def blocked_pair(self, first, second):
        if str(first) == str(second):
            return False
        return bool(self.client.select_one(self.blocks_table, blocker_id=str(first), blocked_id=str(second))
                    or self.client.select_one(self.blocks_table, blocker_id=str(second), blocked_id=str(first)))

    def blocked_page(self, uid, after, limit):
        filters = {"blocked_id_gt": after} if after else {}
        rows = self.client.select(self.blocks_table, blocker_id=str(uid), order="blocked_id.asc", limit=limit,
                                  columns="profile:app_users!user_blocks_blocked_id_fkey(id,username)", **filters)
        return [row["profile"] for row in rows]

    def unblock_user(self, blocker_id, blocked_id):
        return self.client.delete(
            self.blocks_table,
            blocker_id=str(blocker_id),
            blocked_id=str(blocked_id),
        )

    def blocked_user_ids(self, user_id, *, include_blocked_by=True):
        ids = set()
        blocked = self.client.select(self.blocks_table, blocker_id=str(user_id), columns="blocked_id")
        ids.update(str(row["blocked_id"]) for row in blocked if row.get("blocked_id"))
        if include_blocked_by:
            blocked_by = self.client.select(self.blocks_table, blocked_id=str(user_id), columns="blocker_id")
            ids.update(str(row["blocker_id"]) for row in blocked_by if row.get("blocker_id"))
        return ids

    def list_follower_ids(self, user_id):
        rows = self.client.select(self.follows_table, following_id=str(user_id), columns="follower_id")
        return [row["follower_id"] for row in rows]

    def _following_for_user(self, user_id):
        rows = self.client.select(self.follows_table, follower_id=str(user_id), columns="following_id")
        return [row["following_id"] for row in rows]

    def _update_to_payload(self, update):
        if "$set" in update:
            payload = dict(update["$set"])
        else:
            payload = dict(update)
        if "password" in payload:
            payload["password_hash"] = payload.pop("password")
        return payload


class InsertOneResult:
    def __init__(self, inserted_id):
        self.inserted_id = inserted_id
