"""Use the same authoritative totals for the three profile views."""


def build_profile_counts(repos, user_id):
    return {
        **repos.users.social_counts_for(user_id),
        "favorites": repos.favorites.count_for_user(user_id),
    }
