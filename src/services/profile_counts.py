"""Use the same authoritative totals for the three profile views."""


def build_profile_counts(repos, user_id, *, favorite_total=None):
    return {
        **repos.users.social_counts_for(user_id),
        "favorites": favorite_total if favorite_total is not None else repos.favorites.count_for_user(user_id),
    }
