from app.core.scoring import get_variant
from app.core.scoring_composites import (
    build_combo_1_2,
    build_combo_1_3,
    build_combo_1_2_3,
    rank_combo_1_3,
)
from app.core.scoring_tastes import TASTE_PROFILES_KEY, TASTE_SOURCES_KEY


def _movie_play(title: str, tmdb_id: int, genres: list[str], when: str) -> dict:
    return {
        "Name": title,
        "Type": "Movie",
        "ProviderIds": {"Tmdb": str(tmdb_id)},
        "Genres": genres,
        "CommunityRating": 8.0,
        "ProductionYear": 2020,
        "UserData": {"LastPlayedDate": when},
    }


def _show_play(title: str, tmdb_id: int, genres: list[str], when: str) -> dict:
    return {
        "Name": f"{title} episode",
        "SeriesName": title,
        "Type": "Episode",
        "ProviderIds": {"Tmdb": str(tmdb_id)},
        "Genres": genres,
        "CommunityRating": 8.0,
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


def _old_sci_fi() -> list[dict]:
    return [
        _movie_play(f"Old SciFi {index}", 5000 + index, ["Sci-Fi & Fantasy"], "2024-01-01T20:00:00Z")
        for index in range(45)
    ]


def test_combo_1_2_contains_canonical_genres_and_time_decay() -> None:
    history = _old_sci_fi() + [
        _movie_play(f"Recent Drama {index}", 6000 + index, ["Drama"], "2026-01-05T20:00:00Z")
        for index in range(5)
    ]

    combo_profile = build_combo_1_2("alex", history, [])
    ranked_genres = [entry["genre"] for entry in combo_profile["ranked_genres"]]

    assert combo_profile["primary_genres"][0] == "Drama"  # step 2 time decay wins
    assert "Science Fiction" in ranked_genres  # step 1 canonicalised old plays
    assert "Sci-Fi & Fantasy" not in ranked_genres


def test_combo_1_3_contains_canonical_genres_and_separate_tastes() -> None:
    history = [
        _movie_play(f"Action Movie {index}", 7000 + index, ["Action & Adventure"], f"2025-11-0{index + 1}T20:00:00Z")
        for index in range(3)
    ] + [
        _show_play(f"Comedy Show {index}", 8000 + index, ["Comedy"], f"2025-12-0{index + 1}T20:00:00Z")
        for index in range(6)
    ]

    profile = build_combo_1_3("alex", history, [])
    movie_profile = profile[TASTE_PROFILES_KEY]["movie"]
    tv_profile = profile[TASTE_PROFILES_KEY]["tv"]

    assert profile[TASTE_SOURCES_KEY] == {"movie": "separate", "tv": "separate"}
    assert "Action" in profile["top_genres"]
    assert "Action & Adventure" not in profile["top_genres"]
    assert movie_profile["primary_genres"][0] == "Action"
    assert tv_profile["primary_genres"][0] == "Comedy"

    movie_candidate = _candidate("movie", "Action Candidate", ["Action"], 9001)
    scored = rank_combo_1_3(profile, [movie_candidate])
    assert scored[0][0]["recommendation_features"]["matched_primary_genres"] == ["Action"]


def test_combo_1_2_3_contains_all_three_behaviours() -> None:
    history = _old_sci_fi() + [
        _movie_play(f"Recent Action {index}", 7100 + index, ["Action & Adventure"], f"2026-01-0{index + 1}T20:00:00Z")
        for index in range(3)
    ] + [
        _show_play(f"Comedy Show {index}", 8100 + index, ["Comedy"], f"2025-12-0{index + 1}T20:00:00Z")
        for index in range(6)
    ]

    profile = build_combo_1_2_3("alex", history, [])
    movie_profile = profile[TASTE_PROFILES_KEY]["movie"]
    tv_profile = profile[TASTE_PROFILES_KEY]["tv"]
    movie_genres = [entry["genre"] for entry in movie_profile["ranked_genres"]]

    assert profile[TASTE_SOURCES_KEY] == {"movie": "separate", "tv": "separate"}
    assert movie_profile["primary_genres"][0] == "Action"  # canonical + time decay
    assert "Science Fiction" in movie_genres
    assert "Sci-Fi & Fantasy" not in movie_genres
    assert tv_profile["primary_genres"][0] == "Comedy"


def test_combo_variants_are_registered_and_step2_halflife_variants_exist() -> None:
    for name in ("combo_1_2", "combo_1_3", "combo_1_2_3", "step2_halflife_30", "step2_halflife_180"):
        assert get_variant(name).name == name
