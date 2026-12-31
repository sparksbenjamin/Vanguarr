import pytest

from app.core.scoring import get_variant
from app.core.scoring_release import (
    build_scoring_context,
    household_profiles_from_store,
    rank_candidates_for_version,
)
from app.core.services import VanguarrService
from app.core.settings import DB_MANAGED_SETTING_FIELDS, Settings
from app.judge import evaluate_export


def _history_item(media_type: str, title: str, when: str) -> dict:
    if media_type == "tv":
        return {
            "Id": f"ep-{title}",
            "Name": f"{title} episode",
            "SeriesName": title,
            "Type": "Episode",
            "ProviderIds": {"Tmdb": "501"},
            "Genres": ["Drama"],
            "Overview": "A television drama about a family.",
            "CommunityRating": 8.0,
            "ProductionYear": 2020,
            "UserData": {"LastPlayedDate": when},
        }
    return {
        "Id": f"movie-{title}",
        "Name": title,
        "Type": "Movie",
        "ProviderIds": {"Tmdb": "101"},
        "Genres": ["Thriller"],
        "Overview": "A clever crew plans a bank heist in Paris.",
        "CommunityRating": 8.0,
        "ProductionYear": 2019,
        "UserData": {"LastPlayedDate": when},
    }


def _candidate(
    media_type: str,
    title: str,
    tmdb_id: int,
    *,
    genre: str,
    overview: str,
    rating: float = 7.5,
    vote_count: int = 100,
    added_at: str = "2020-01-01T00:00:00Z",
) -> dict:
    return {
        "media_type": media_type,
        "media_id": tmdb_id,
        "title": title,
        "overview": overview,
        "genres": [genre],
        "rating": rating,
        "vote_count": vote_count,
        "popularity": 10.0,
        "release_date": "2020-05-01",
        "library_added_at": added_at,
        "sources": ["library:indexed"],
        "source_lanes": ["available_library"],
        "external_ids": {"tmdb": str(tmdb_id)},
    }


def _story() -> tuple[dict, list[dict], dict]:
    history = [
        _history_item("movie", "Loved Heist", "2025-09-01T20:00:00Z"),
        _history_item("tv", "Loved Drama", "2025-09-02T20:00:00Z"),
    ]
    profile = get_variant("baseline").build_profile("alex", history, [])
    candidates = [
        _candidate(
            "movie",
            "Heist Neighbour",
            2001,
            genre="Thriller",
            overview="A clever crew plans a bank heist in Paris.",
            rating=7.0,
            vote_count=50,
        ),
        _candidate(
            "movie",
            "Farm Drama",
            2002,
            genre="Drama",
            overview="A quiet family inherits a farm in the countryside.",
            rating=8.5,
            vote_count=500,
        ),
        _candidate(
            "tv",
            "Loved Drama Show",
            3001,
            genre="Drama",
            overview="A television drama about a family.",
            rating=8.0,
            vote_count=200,
        ),
        _candidate(
            "tv",
            "Comedy Show",
            3002,
            genre="Comedy",
            overview="A workplace comedy.",
            rating=7.0,
            vote_count=50,
        ),
    ]
    context = build_scoring_context(
        username="alex",
        history=history,
        hearts=[],
        candidate_pool=candidates,
        peer_profiles=[
            {
                "username": "sam",
                "history": [
                    {
                        "Name": "Heist Neighbour",
                        "Type": "Movie",
                        "UserData": {"LastPlayedDate": "2025-10-01T20:00:00Z"},
                    }
                ],
            }
        ],
    )
    return profile, candidates, context


def test_scoring_version_defaults_to_baseline_and_accepts_v040() -> None:
    settings = Settings()
    assert settings.scoring_version == "baseline"
    assert Settings(scoring_version="V040_MOVIES_PART3").scoring_version == "v040_movies_part3"
    assert Settings(scoring_version="").scoring_version == "baseline"
    with pytest.raises(ValueError):
        Settings(scoring_version="unknown-version")
    definition = next(
        field for field in DB_MANAGED_SETTING_FIELDS if field.key == "scoring_version"
    )
    assert ("baseline", "Baseline (current production scoring)") in definition.choices
    assert any(value == "v040_movies_part3" for value, _label in definition.choices)


def test_baseline_version_is_exactly_today_scoring() -> None:
    profile, candidates, _context = _story()
    direct = VanguarrService._rank_candidate_pool(candidates, profile_summary=profile)
    versioned = rank_candidates_for_version(
        candidates,
        profile_summary=profile,
        scoring_version="baseline",
    )
    assert [
        (candidate["title"], candidate["recommendation_features"]["deterministic_score"])
        for candidate in versioned
    ] == [
        (candidate["title"], candidate["recommendation_features"]["deterministic_score"])
        for candidate in direct
    ]


def test_v040_first_release_scores_movies_by_sources_and_keeps_shows_on_today() -> None:
    profile, candidates, context = _story()
    baseline = rank_candidates_for_version(candidates, profile_summary=profile)
    baseline_by_title = {
        candidate["title"]: candidate["recommendation_features"]["deterministic_score"]
        for candidate in baseline
    }

    release = rank_candidates_for_version(
        candidates,
        profile_summary=profile,
        scoring_version="v040_movies_part3",
        scoring_context=context,
    )
    by_title = {candidate["title"]: candidate for candidate in release}

    for title in ("Heist Neighbour", "Farm Drama"):
        features = by_title[title]["recommendation_features"]
        assert set(features["v040_score_breakdown"]) == {
            "franchise_cast_theme",
            "tmdb_recommendations",
            "similar_taste_people",
            "household",
            "popular",
            "new",
        }
        assert features["v040_source_weights"] == pytest.approx(
            {source: 1 / 6 for source in features["v040_source_weights"]}
        )
        assert 0.0 <= features["deterministic_score"] <= 1.0
        assert features["baseline_deterministic_score"] == pytest.approx(baseline_by_title[title])
        assert "v040_pick_sources" in features

    for title in ("Loved Drama Show", "Comedy Show"):
        features = by_title[title]["recommendation_features"]
        assert "v040_score_breakdown" not in features
        assert features["deterministic_score"] == pytest.approx(baseline_by_title[title])
    movie_order = [candidate["title"] for candidate in release if candidate["media_type"] == "movie"]
    assert movie_order.index("Heist Neighbour") < movie_order.index("Farm Drama")
    reasons = VanguarrService._compose_suggestion_reasoning(by_title["Heist Neighbour"])
    assert "V-040 sources:" in reasons

    service_ranked = VanguarrService._rank_candidate_pool(
        candidates,
        profile_summary=profile,
        scoring_version="v040_movies_part3",
        scoring_context=context,
    )
    assert any(
        "v040_score_breakdown" in candidate["recommendation_features"]
        for candidate in service_ranked
        if candidate["media_type"] == "movie"
    )


def test_v040_household_context_reads_other_stored_profiles() -> None:
    class FakeStore:
        def list_profiles(self):
            return ["alex", "sam"]

        def read_payload(self, name):
            if name == "sam":
                return {
                    "top_titles": [{"title": "Heist Neighbour", "media_type": "movie"}],
                    "favorite_titles": [{"title": "Loved Drama Show", "media_type": "tv"}],
                }
            return {"top_titles": [{"title": "Ignored Own Title", "media_type": "movie"}]}

    peers = household_profiles_from_store(FakeStore(), current_username="alex")
    assert [peer["username"] for peer in peers] == ["sam"]
    titles = {
        (item.get("Name"), item.get("SeriesName"), item.get("Type"))
        for item in peers[0]["history"]
    }
    assert ("Heist Neighbour", None, "Movie") in titles
    assert ("Loved Drama Show episode", "Loved Drama Show", "Episode") in titles


def test_v040_first_release_variant_is_judge_visible() -> None:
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
                        "Id": "show-2001-a",
                        "SeriesName": "Loved Show",
                        "Name": "Loved Show ep 1",
                        "Type": "Episode",
                        "ProviderIds": {"Tmdb": "2001"},
                        "Genres": ["Drama"],
                        "UserData": {"LastPlayedDate": "2025-09-02T20:00:00Z"},
                    },
                    {
                        "Id": "movie-1001-b",
                        "Name": "Newly Watched",
                        "Type": "Movie",
                        "ProviderIds": {"Tmdb": "2002"},
                        "Genres": ["Drama"],
                        "UserData": {"LastPlayedDate": "2026-01-05T20:00:00Z"},
                    },
                ],
                "hearts": [],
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
            {
                "Id": "item-2001-tv",
                "Name": "Loved Show",
                "Type": "Series",
                "ProviderIds": {"Tmdb": "2001"},
                "Genres": ["Drama"],
                "DateCreated": "2020-01-01T00:00:00Z",
                "Overview": "A television drama.",
            },
            {
                "Id": "item-3002-tv",
                "Name": "Comedy Show",
                "Type": "Series",
                "ProviderIds": {"Tmdb": "3002"},
                "Genres": ["Comedy"],
                "DateCreated": "2020-01-01T00:00:00Z",
                "Overview": "A comedy.",
            },
        ],
    }
    report = evaluate_export(
        export,
        variant_names=["baseline", "v040_movies_part3"],
        cutoff_days=(14,),
    )
    assert "v040_movies_part3" in report["variants"]
    assert (
        report["variants"]["v040_movies_part3"]["summary"]["hidden_total"]
        == report["variants"]["baseline"]["summary"]["hidden_total"]
    )
