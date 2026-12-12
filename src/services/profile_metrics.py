"""Format bounded profile aggregates without exposing internal scoring fields."""


def get_taste_label(s):
    if s >= 80:
        return "Soulmate"
    if s >= 60:
        return "Strong match"
    if s >= 40:
        return "Some overlap"
    if s >= 20:
        return "Different lanes"
    return "Polar opposites"


def compatibility_payload(metrics, *, same_user):
    items = metrics["sharedCount"] / (metrics["totalCompared"] or 1)
    artists = metrics["artistOverlap"] / (metrics["artistPool"] or 1)
    diff = metrics["averageDiff"]
    ratings = max(0, 1 - diff / 9) if diff is not None else 0
    score = 100 if same_user else round((items * 0.55 + artists * 0.25 + ratings * 0.20) * 100)
    closest = [
        {**row, **{key: float(row[key]) for key in ("yourRating", "theirRating", "diff")}}
        for row in metrics["closestRatings"]
    ]
    return {
        "score": score,
        "tasteLabel": get_taste_label(score),
        "sharedCount": metrics["sharedCount"],
        "totalCompared": metrics["totalCompared"],
        "sharedItems": metrics["sharedItems"],
        "topSharedArtists": metrics["topSharedArtists"],
        "sharedRatingsCount": metrics["sharedRatingsCount"],
        "closestRatings": closest,
    }


def unlocked_badges(progress, latest_import):
    # Keep the three capped progress fields in songbox_badge_progress in sync
    # with the maximum thresholds for favorites, following and artists.
    avg_rating = progress["average"]
    account_age_days = progress["accountDays"] or 0
    import_summary = (latest_import or {}).get("summary") or {}
    imported_plays = int(import_summary.get("processedPlays") or 0)
    imported_hours = float(import_summary.get("totalHours") or 0)
    imported_years = import_summary.get("topYears") or []
    active_import_years = int(import_summary.get("activeYears") or len(imported_years) or 0)
    top_imported_year_hours = max([float(year.get("hours") or 0) for year in imported_years] or [0])

    badges = []

    def add_badge(bid, name, description, icon, rarity, condition):
        if condition:
            badges.append(
                {
                    "id": bid,
                    "name": name,
                    "description": description,
                    "icon": icon,
                    "unlocked": True,
                    "rarity": rarity,
                }
            )

    add_badge(
        "album_hunter", "Album Hunter", "Rated 10+ albums", "headphones", "common", progress["albums"] >= 10
    )
    add_badge("song_critic", "Song Critic", "Rated 20+ songs", "music", "common", progress["songs"] >= 20)
    add_badge(
        "explorer", "Explorer", "Discovered 20+ unique artists", "globe", "common", progress["artists"] >= 20
    )
    add_badge("collector", "Collector", "Saved 20+ favorites", "heart", "common", progress["favorites"] >= 20)
    add_badge(
        "night_owl", "Night Owl", "Rated music after midnight", "moon-o", "uncommon", progress["night"] >= 5
    )
    add_badge(
        "harsh_critic",
        "Harsh Critic",
        "Average rating below 4.0",
        "frown-o",
        "rare",
        avg_rating > 0 and avg_rating < 4.0 and progress["ratingCount"] >= 10,
    )
    add_badge(
        "generous_rater",
        "Generous Rater",
        "Average rating above 8.5",
        "smile-o",
        "rare",
        avg_rating > 8.5 and progress["ratingCount"] >= 10,
    )
    add_badge(
        "social_butterfly",
        "Social Butterfly",
        "Following 10+ users",
        "users",
        "common",
        progress["following"] >= 10,
    )
    add_badge(
        "consistent",
        "Consistent",
        "Active in 3+ different months",
        "calendar",
        "uncommon",
        progress["months"] >= 3,
    )
    add_badge("veteran", "Veteran", "6+ months on SongBox", "star", "epic", account_age_days >= 180)
    add_badge("deep_diver", "Deep Diver", "Rated 50+ albums", "folder-open", "rare", progress["albums"] >= 50)
    add_badge(
        "track_archivist", "Track Archivist", "Rated 100+ songs", "list-ol", "rare", progress["songs"] >= 100
    )
    add_badge(
        "taste_nomad",
        "Taste Nomad",
        "Discovered 75+ unique artists",
        "map-o",
        "rare",
        progress["artists"] >= 75,
    )
    add_badge(
        "circle_maker",
        "Circle Maker",
        "Following 25+ listeners",
        "group",
        "rare",
        progress["following"] >= 25,
    )
    add_badge(
        "canon_builder",
        "Canon Builder",
        "Saved 100+ favorites",
        "bookmark",
        "epic",
        progress["favorites"] >= 100,
    )
    add_badge(
        "midnight_curator",
        "Midnight Curator",
        "Rated 25+ tracks after midnight",
        "moon-o",
        "epic",
        progress["night"] >= 25,
    )
    add_badge(
        "golden_ear",
        "Golden Ear",
        "Average rating above 8.7 across 30+ ratings",
        "diamond",
        "epic",
        avg_rating > 8.7 and progress["ratingCount"] >= 30,
    )
    add_badge(
        "hard_to_please",
        "Hard To Please",
        "Average rating below 4.0 across 30+ ratings",
        "bolt",
        "epic",
        avg_rating > 0 and avg_rating < 4.0 and progress["ratingCount"] >= 30,
    )
    add_badge(
        "seasoned_listener",
        "Seasoned Listener",
        "Active in 6+ different months",
        "calendar-check-o",
        "epic",
        progress["months"] >= 6,
    )
    add_badge(
        "founding_listener",
        "Founding Listener",
        "1+ year on SongBox",
        "flag",
        "epic",
        account_age_days >= 365,
    )
    add_badge(
        "archive_keeper",
        "Archive Keeper",
        "Imported Spotify listening history",
        "archive",
        "epic",
        bool(latest_import),
    )
    add_badge(
        "era_mapper",
        "Era Mapper",
        "Spotify archive spans 5+ strong listening years",
        "line-chart",
        "epic",
        active_import_years >= 5,
    )
    add_badge(
        "the_archivist",
        "The Archivist",
        "Imported 5,000+ Spotify plays",
        "database",
        "legendary",
        imported_plays >= 5000,
    )
    add_badge(
        "time_capsule",
        "Time Capsule",
        "Spotify archive contains 1,000+ listening hours",
        "clock-o",
        "legendary",
        imported_hours >= 1000,
    )
    add_badge(
        "single_year_saga",
        "Single-Year Saga",
        "One archive year has 250+ listening hours",
        "trophy",
        "legendary",
        top_imported_year_hours >= 250,
    )
    add_badge(
        "taste_oracle",
        "Taste Oracle",
        "200+ ratings, 100+ favorites, and 6 active months",
        "magic",
        "legendary",
        progress["ratingCount"] >= 200 and progress["favorites"] >= 100 and progress["months"] >= 6,
    )

    return badges
