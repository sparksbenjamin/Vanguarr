from app.core.genre_vocab import canonical_genre, canonical_genres
from app.core.scoring import get_variant


def _history_item(title: str, genres: list[str], when: str = "2025-11-01T20:00:00Z") -> dict:
    return {
        "Name": title,
        "Type": "Movie",
        "ProviderIds": {"Tmdb": "1001"},
        "Genres": genres,
        "CommunityRating": 8.0,
        "ProductionYear": 2020,
        "UserData": {"LastPlayedDate": when},
    }


def _candidate(title: str, genres: list[str], media_id: int = 7) -> dict:
    return {
        "media_type": "movie",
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


def test_genre_vocab_maps_known_source_aliases_to_one_name() -> None:
    pairs = [
        ("Sci-Fi & Fantasy", "Science Fiction"),
        ("science fiction", "Science Fiction"),
        ("Reality-TV", "Reality"),
        ("Action & Adventure", "Action"),
        ("Kids", "Family"),
        ("Family", "Family"),
        ("TV-Movie", "TV Movie"),
        ("film-noir", "Film Noir"),
    ]
    for raw, expected in pairs:
        assert canonical_genre(raw) == expected
    assert canonical_genre("Made Up Genre") == "Made Up Genre"
    assert canonical_genres(["Sci-Fi & Fantasy", "Science Fiction", "Drama"]) == [
        "Science Fiction",
        "Drama",
    ]


def test_step1_genre_variant_matches_profile_and_candidate_alias_names() -> None:
    history = [_history_item("Seed Film", ["Sci-Fi & Fantasy"])]
    candidate = _candidate("Alias Film", ["Science Fiction"])
    baseline = get_variant("baseline")
    step1 = get_variant("step1_genre_vocab")

    baseline_profile = baseline.build_profile("alex", history, [])
    step1_profile = step1.build_profile("alex", history, [])

    assert "Sci-Fi & Fantasy" in baseline_profile["primary_genres"]
    assert "Science Fiction" in step1_profile["primary_genres"]

    baseline_ranked = baseline.rank_candidates(baseline_profile, [candidate])
    step1_ranked = step1.rank_candidates(step1_profile, [candidate])

    assert step1_ranked[0][0]["genres"] == ["Science Fiction"]
    assert step1_ranked[0][1] > baseline_ranked[0][1]
    assert "Science Fiction" in step1_ranked[0][0]["recommendation_features"]["matched_primary_genres"]
