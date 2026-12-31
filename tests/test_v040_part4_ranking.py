from app.core.scoring import get_variant
from app.core.v040_candidates import CANDIDATE_SOURCES
from app.core.v040_ranking import (
    DEFAULT_RIDGE_STRENGTH,
    fit_ranking_weights,
    fit_weights_from_samples,
)
from app.judge import evaluate_export


def _zero_features() -> dict[str, float]:
    return {source: 0.0 for source in CANDIDATE_SOURCES}


def test_fit_weights_shrinks_toward_equal_and_follows_expected_enjoyment() -> None:
    samples = [
        ({**_zero_features(), "franchise_cast_theme": 1.2, "household": -0.2}, 0.95),
        ({**_zero_features(), "franchise_cast_theme": 0.8, "household": -0.1}, 0.85),
        ({**_zero_features(), "franchise_cast_theme": -0.9, "household": 0.1}, 0.1),
        ({**_zero_features(), "franchise_cast_theme": -1.1, "household": 0.2}, 0.05),
    ]
    low_ridge = fit_weights_from_samples(samples, ridge_strength=0.5)
    high_ridge = fit_weights_from_samples(samples, ridge_strength=100.0)
    equal = 1.0 / len(CANDIDATE_SOURCES)

    assert abs(sum(low_ridge.values()) - 1.0) < 1e-9
    assert abs(sum(high_ridge.values()) - 1.0) < 1e-9
    assert all(weight >= 0.0 for weight in low_ridge.values())
    assert low_ridge["franchise_cast_theme"] > low_ridge["household"]
    assert low_ridge["franchise_cast_theme"] > high_ridge["franchise_cast_theme"]
    assert abs(high_ridge["franchise_cast_theme"] - equal) < abs(
        low_ridge["franchise_cast_theme"] - equal
    )
    assert fit_weights_from_samples([], ridge_strength=DEFAULT_RIDGE_STRENGTH) == {
        source: equal for source in CANDIDATE_SOURCES
    }


def _item(media_type: str, title: str, when: str, overview: str) -> dict:
    return {
        "Id": f"{media_type}-{title}",
        "Name": title,
        "SeriesName": title if media_type == "tv" else None,
        "Type": "Movie" if media_type == "movie" else "Episode",
        "Genres": ["Thriller"] if media_type == "movie" else ["Comedy"],
        "Overview": overview,
        "UserData": {"LastPlayedDate": when},
    }


def _candidate(media_type: str, title: str, overview: str) -> dict:
    stable_number = sum(ord(character) for character in f"{media_type}:{title}") + len(title)
    return {
        "media_type": media_type,
        "media_id": stable_number,
        "title": title,
        "overview": overview,
        "genres": ["Thriller"] if media_type == "movie" else ["Comedy"],
        "rating": 7.5,
        "vote_count": 100,
        "popularity": 10.0,
        "release_date": "2020-01-01",
        "external_ids": {"tmdb": str(stable_number)},
        "_library_added_at": 1_577_836_800.0,
    }


def _fit_context() -> tuple[dict, list[dict]]:
    movie_overview = "A clever crew plans a bank heist in Paris."
    farm_overview = "A quiet family inherits a farm in the countryside."
    tv_overview = "A television show about people in a city."

    history: list[dict] = []
    candidates: list[dict] = []
    for index in range(6):
        when = f"2025-09-{1 + index * 2:02d}T20:00:00Z"
        title = f"Movie {index}"
        history.append(_item("movie", title, when, movie_overview))
        candidates.append(_candidate("movie", title, movie_overview))
    for index in range(6, 12):
        candidates.append(_candidate("movie", f"Movie {index}", farm_overview))

    for index in range(6):
        when = f"2025-09-{1 + index * 2:02d}T20:00:00Z"
        title = f"Show {index}"
        history.append(_item("tv", title, when, tv_overview))
        candidates.append(_candidate("tv", title, tv_overview))
    for index in range(6, 12):
        candidates.append(_candidate("tv", f"Show {index}", tv_overview))

    peer_history = [
        _item("tv", "Show 2", "2025-09-04T20:00:00Z", tv_overview),
        _item("tv", "Show 3", "2025-09-04T21:00:00Z", tv_overview),
        _item("tv", "Show 4", "2025-09-08T20:00:00Z", tv_overview),
        _item("tv", "Show 5", "2025-09-08T21:00:00Z", tv_overview),
    ]
    context = {
        "username": "alex",
        "history": history,
        "hearts": [],
        "cutoff": 1_760_000_000.0,
        "users": [{"username": "sam", "history": peer_history}],
        "metadata": {},
        "movielens": None,
        "library_candidates": candidates,
        "enjoyment": {
            "movie:movie 2": 0.9,
            "movie:movie 3": 0.9,
            "movie:movie 4": 0.9,
            "movie:movie 5": 0.9,
            "tv:show 2": {"share_watched": 0.9},
            "tv:show 3": {"share_watched": 0.9},
            "tv:show 4": {"share_watched": 0.9},
            "tv:show 5": {"share_watched": 0.9},
        },
    }
    return context, candidates


def test_part4_fits_movies_and_shows_apart_on_earlier_periods_with_enjoyment_target() -> None:
    context, candidates = _fit_context()
    fit = fit_ranking_weights(context, candidates)

    movie_fit = fit["movie"]
    tv_fit = fit["tv"]
    assert movie_fit["periods"] == 2
    assert tv_fit["periods"] == 2
    assert movie_fit["samples"] > 0
    assert tv_fit["samples"] > 0
    assert movie_fit["target_mode"] == "enjoyment"
    assert tv_fit["target_mode"] == "enjoyment"
    assert movie_fit["fit_used"] is True
    assert tv_fit["fit_used"] is True
    assert movie_fit["weights"]["franchise_cast_theme"] > movie_fit["weights"]["household"]
    assert tv_fit["weights"]["household"] > tv_fit["weights"]["franchise_cast_theme"]
    assert sum(movie_fit["weights"].values()) == 1.0 or abs(
        sum(movie_fit["weights"].values()) - 1.0
    ) < 1e-9


def test_part4_variant_explains_scores_and_falls_back_to_equal_without_history() -> None:
    variant = get_variant("v040_part4_ranking")
    assert variant.rank_with_context is not None

    context, candidates = _fit_context()
    ranked = variant.rank_with_context({}, candidates, context)
    by_identity = {
        (candidate["media_type"], candidate["title"]): candidate[
            "recommendation_features"
        ]
        for candidate, _score in ranked
    }
    movie_features = by_identity[("movie", "Movie 2")]
    tv_features = by_identity[("tv", "Show 2")]
    assert movie_features["v040_source_weights"]["franchise_cast_theme"] > movie_features[
        "v040_source_weights"
    ]["household"]
    assert tv_features["v040_source_weights"]["household"] > tv_features[
        "v040_source_weights"
    ]["franchise_cast_theme"]
    assert movie_features["v040_fit"]["target_mode"] == "enjoyment"
    assert set(movie_features["score_breakdown"]) == set(CANDIDATE_SOURCES)
    for candidate, score in ranked:
        features = candidate["recommendation_features"]
        assert abs(sum(features["score_breakdown"].values()) - score) < 1e-6
        assert abs(sum(features["v040_source_weights"].values()) - 1.0) < 1e-6

    context, candidates = _fit_context()
    eligible_only = [candidate for candidate in candidates if candidate["title"] in {"Movie 8", "Show 8"}]
    eligible_ranked = variant.rank_with_context({}, eligible_only, context)
    eligible_features = eligible_ranked[0][0]["recommendation_features"]
    assert eligible_features["v040_fit"]["periods"] == 2
    assert eligible_features["v040_fit"]["target_mode"] == "enjoyment"

    tiny_context = {
        "username": "alex",
        "history": [_item("movie", "Only Movie", "2025-09-01T20:00:00Z", "A heist.")],
        "hearts": [],
        "cutoff": 1_760_000_000.0,
        "users": [],
    }
    tiny_ranked = variant.rank_with_context({}, [_candidate("movie", "Only Movie", "A heist.")], tiny_context)
    tiny_features = tiny_ranked[0][0]["recommendation_features"]
    assert tiny_features["v040_fit"]["target_mode"] == "insufficient_history"
    assert tiny_features["v040_fit"]["fit_used"] is False
    assert all(
        abs(weight - 1.0 / len(CANDIDATE_SOURCES)) < 1e-9
        for weight in tiny_features["v040_source_weights"].values()
    )


def test_part4_variant_is_judge_visible() -> None:
    export = {
        "schema": "vanguarr.judge.export.v1",
        "exported_at": "2026-01-10T00:00:00Z",
        "users": [
            {
                "username": "alex",
                "history": [
                    {
                        "Id": "movie-1001-a",
                        "Name": "Loved Heist",
                        "Type": "Movie",
                        "ProviderIds": {"Tmdb": "1001"},
                        "Genres": ["Thriller"],
                        "Overview": "A clever crew plans a bank heist in Paris.",
                        "UserData": {"LastPlayedDate": "2025-09-01T20:00:00Z"},
                    },
                    {
                        "Id": "movie-1001-b",
                        "Name": "Newly Watched",
                        "Type": "Movie",
                        "ProviderIds": {"Tmdb": "2002"},
                        "Genres": ["Drama"],
                        "Overview": "A farm story.",
                        "UserData": {"LastPlayedDate": "2026-01-05T20:00:00Z"},
                    },
                ],
                "hearts": [],
                "enjoyment": {"movie:newly watched": 0.8},
            }
        ],
        "library": [
            {
                "Id": "item-1001",
                "Name": "Loved Heist",
                "Type": "Movie",
                "ProviderIds": {"Tmdb": "1001"},
                "Genres": ["Thriller"],
                "DateCreated": "2020-01-01T00:00:00Z",
                "Overview": "A clever crew plans a bank heist in Paris.",
            },
            {
                "Id": "item-2001",
                "Name": "Heist Neighbour",
                "Type": "Movie",
                "ProviderIds": {"Tmdb": "2001"},
                "Genres": ["Thriller"],
                "DateCreated": "2020-01-01T00:00:00Z",
                "Overview": "A clever crew plans a bank heist in Paris.",
            },
            {
                "Id": "item-2002",
                "Name": "Newly Watched",
                "Type": "Movie",
                "ProviderIds": {"Tmdb": "2002"},
                "Genres": ["Drama"],
                "DateCreated": "2020-01-01T00:00:00Z",
                "Overview": "A farm story.",
            },
        ],
    }
    report = evaluate_export(
        export,
        variant_names=["baseline", "v040_part4_ranking"],
        cutoff_days=(14,),
    )
    assert "v040_part4_ranking" in report["variants"]
    assert (
        report["variants"]["v040_part4_ranking"]["summary"]["hidden_total"]
        == report["variants"]["baseline"]["summary"]["hidden_total"]
    )
