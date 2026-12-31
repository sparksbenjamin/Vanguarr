from app.core.scoring import get_variant
from app.core.scoring_tastes import (
    TASTE_PROFILES_KEY,
    TASTE_SOURCES_KEY,
    build_separate_tastes_profile,
)


def _history_item(media_type: str, title: str, tmdb_id: int, genres: list[str], when: str) -> dict:
    if media_type == "tv":
        return {
            "Name": f"{title} episode",
            "SeriesName": title,
            "Type": "Episode",
            "ProviderIds": {"Tmdb": str(tmdb_id)},
            "Genres": genres,
            "CommunityRating": 7.5,
            "ProductionYear": 2020,
            "UserData": {"LastPlayedDate": when},
        }
    return {
        "Name": title,
        "Type": "Movie",
        "ProviderIds": {"Tmdb": str(tmdb_id)},
        "Genres": genres,
        "CommunityRating": 7.5,
        "ProductionYear": 2020,
        "UserData": {"LastPlayedDate": when},
    }


def _candidate(media_type: str, title: str, genres: list[str], media_id: int) -> dict:
    return {
        "media_type": media_type,
        "media_id": media_id,
        "title": title,
        "genres": genres,
        "rating": 7.5,
        "vote_count": 100,
        "popularity": 40.0,
        "release_date": "2020-05-01",
        "sources": ["library:available"],
        "source_lanes": ["available_library"],
        "media_info": {"status": "available"},
    }


def _mixed_history() -> list[dict]:
    history = []
    for index in range(6):
        history.append(
            _history_item(
                "tv",
                f"Show {index}",
                3000 + index,
                ["Comedy", "Drama", "Romance", "Family"],
                f"2025-12-{index + 1:02d}T20:00:00Z",
            )
        )
    for index in range(3):
        history.append(
            _history_item(
                "movie",
                f"Action Movie {index}",
                4000 + index,
                ["Action"],
                f"2025-11-{index + 1:02d}T20:00:00Z",
            )
        )
    return history


def test_step3_separate_tastes_uses_movie_profile_for_movies_and_show_profile_for_shows() -> None:
    history = _mixed_history()
    action_movie = _candidate("movie", "Action Candidate", ["Action"], 9001)
    comedy_show = _candidate("tv", "Comedy Candidate", ["Comedy"], 9002)
    baseline = get_variant("baseline")
    step3 = get_variant("step3_separate_tastes")

    baseline_profile = baseline.build_profile("alex", history, [])
    step3_profile = step3.build_profile("alex", history, [])

    assert step3_profile[TASTE_SOURCES_KEY] == {"movie": "separate", "tv": "separate"}
    assert "Comedy" in baseline_profile["primary_genres"]
    assert "Action" not in baseline_profile["primary_genres"]

    baseline_movie = baseline.rank_candidates(baseline_profile, [action_movie])[0]
    step3_movie = step3.rank_candidates(step3_profile, [action_movie])[0]
    assert step3_movie[1] > baseline_movie[1]
    assert step3_movie[0]["recommendation_features"]["matched_primary_genres"] == ["Action"]

    baseline_show = baseline.rank_candidates(baseline_profile, [comedy_show])[0]
    step3_show = step3.rank_candidates(step3_profile, [comedy_show])[0]
    assert step3_show[0]["recommendation_features"]["matched_primary_genres"] == ["Comedy"]
    assert step3_show[1] >= baseline_show[1]


def test_step3_thin_side_falls_back_to_joint_profile() -> None:
    history = [
        item
        for item in _mixed_history()
        if item.get("Name") not in {"Action Movie 1", "Action Movie 2"}
    ]

    profile = build_separate_tastes_profile("alex", history, [])
    movie_candidate = _candidate("movie", "Action Candidate", ["Action"], 9001)
    baseline = get_variant("baseline")
    step3 = get_variant("step3_separate_tastes")

    assert profile[TASTE_SOURCES_KEY]["movie"] == "joint"
    assert profile[TASTE_PROFILES_KEY]["movie"] is None
    assert profile[TASTE_SOURCES_KEY]["tv"] == "separate"

    baseline_score = baseline.rank_candidates(profile, [movie_candidate])[0][1]
    step3_score = step3.rank_candidates(profile, [movie_candidate])[0][1]
    assert step3_score == baseline_score
