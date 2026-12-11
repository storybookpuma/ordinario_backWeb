from flask import current_app
from flask_jwt_extended import get_jwt_identity


def get_repositories():
    return current_app.extensions["repositories"]


def get_cache():
    return current_app.extensions.get("cache")


def get_session_user(repos):
    identity = get_jwt_identity()
    cache = get_cache()
    cache_key = f"session_user:{identity}"
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        return cached
    finder = getattr(repos.users, "find_session_by_identity", None) or getattr(repos.users, "find_session_by_email", repos.users.find_by_email)
    user = finder(identity)
    if user and cache:
        cache.set(cache_key, user, ttl=60)
    return user


def get_basic_user(repos):
    identity = get_jwt_identity()
    cache = get_cache()
    cache_key = f"basic_user:{identity}"
    cached = cache.get(cache_key) if cache else None
    if cached is not None:
        return cached
    finder = getattr(repos.users, "find_basic_by_identity", None) or getattr(repos.users, "find_basic_by_email", repos.users.find_by_email)
    user = finder(identity)
    if user and cache:
        cache.set(cache_key, user, ttl=60)
    return user


def profile_hidden(repos, target_id):
    identity = get_jwt_identity()
    if not identity:
        return False
    if "@" in str(identity):
        user = repos.users.find_basic_by_identity(identity)
        if not user:
            return True
        identity = user["_id"]
    return str(identity) != str(target_id) and repos.users.blocked_pair(identity, target_id)
