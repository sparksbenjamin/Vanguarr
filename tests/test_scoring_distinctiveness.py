from app.core.scoring import get_variant
from app.core.scoring_distinctiveness import (
    GENRE_AFFINITY_WEIGHT,
    USER_SHARES_KEY,
    build_distinctiveness_profile,
    distinctiveness_component,
)


def _history(title: str, genre: str, tmdb_id: int) -> dict:
    return {
        "Name": title,
        "Type": "Movie",
        "ProviderIds": {"Tmdb": str(tmdb_id)},
        "Genres": [genre],
        "CommunityRating": 8.0,
        "ProductionYear": 2020,
        "UserData": {"LastPlayedDate": "2025-12-01T20:00:00Z"},
    }


def _candidate(title: str, genres: list[str], media_id: int) -> dict:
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


def test_distinctiveness_weights_rarity_and_combinations_without_flat_cap() -> None:
    shares = {"drama": 0.5, "comedy": 0.5}
    library = {"drama": 0.8, "comedy": 0.1}

    drama = distinctiveness_component(["Drama"], shares, library)
    comedy = distinctiveness_component(["Comedy"], shares, library)
    combo = distinctiveness_component(["Drama", "Comedy"], shares, library)
    unseen = distinctiveness_component(["Horror"], shares, library)

    assert unseen == 0.0
    assert 0.0 < drama < comedy < combo
    assert combo < GENRE_AFFINITY_WEIGHT
    assert combo > drama + comedy - 0.02  # combination adds synergy beyond singles


def test_step4_variant_ranks_rare_combination_above_common_single_genre() -> None:
    history = [_history("Drama Seed", "Drama", 1), _history("Comedy Seed", "Comedy", 2)]
    candidates = [
        _candidate(f"Drama {index}", ["Drama"], 100 + index)
        for index in range(8)
    ]
    candidates.extend(
        [
            _candidate("Comedy Rare", ["Comedy"], 200),
            _candidate("Drama Comedy Combo", ["Drama", "Comedy"], 201),
        ]
    )
    step4 = get_variant("step4_distinctiveness")
    profile = step4.build_profile("alex", history, [])

    assert profile[USER_SHARES_KEY]["drama"] == 0.5
    assert profile[USER_SHARES_KEY]["comedy"] == 0.5

    ranked = step4.rank_candidates(profile, candidates)
    by_title = {candidate["title"]: (score, candidate) for candidate, score in ranked}
    combo_score, combo_candidate = by_title["Drama Comedy Combo"]
    rare_score, rare_candidate = by_title["Comedy Rare"]
    common_score, common_candidate = by_title["Drama 0"]

    assert combo_score > rare_score > common_score
    components = [
        float(candidate["recommendation_features"]["score_breakdown"]["genre_affinity"])
        for candidate, _score in ranked
    ]
    assert len(set(components)) > 1
    assert max(components) < GENRE_AFFINITY_WEIGHT
    assert combo_candidate["recommendation_features"]["score_breakdown"]["genre_affinity"] == max(components)
    assert common_candidate["recommendation_features"]["score_breakdown"]["genre_affinity"] == min(components)


def test_step4_profile_embeds_normalized_user_genre_shares() -> None:
    profile = build_distinctiveness_profile("alex", [_history("Drama Seed", "Drama", 1)], [])

    assert profile[USER_SHARES_KEY] == {"drama": 1.0}
