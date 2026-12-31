import math

import pytest

from app.core.scoring import get_variant
from app.core.settings import Settings
from app.core.v041_scoring import (
    RECIPE_GROUPS,
    RecipeIndex,
    _group_score_for_indices,
    _profile_weights,
    score_recipe,
)
from app.judge import evaluate_export


def _title(
    key: str,
    media_type: str,
    title: str,
    *,
    genres: list[str] | None = None,
    overview: str = "",
    tmdb_id: int | None = None,
    added: str = "2020-01-01T00:00:00Z",
) -> dict:
    return {
        "title_key": key,
        "media_type": media_type,
        "tmdb_id": tmdb_id,
        "title": title,
        "genres": genres or [],
        "overview": overview,
        "library_added_at": added,
        "available": True,
        "on_demand": False,
    }


def _facts(
    key: str,
    media_type: str,
    tmdb_id: int,
    *,
    keywords: list[str] | None = None,
    genres: list[str] | None = None,
    cast: list[str] | None = None,
    directors: list[str] | None = None,
    writers: list[str] | None = None,
    creators: list[str] | None = None,
    collection_id: int | None = None,
    collection_name: str | None = None,
    recommendations: list[int] | None = None,
    votes: int = 1000,
    overview: str = "",
) -> dict:
    return {
        "title_key": key,
        "media_type": media_type,
        "tmdb_id": tmdb_id,
        "keywords": keywords or [],
        "genres": genres or [],
        "cast_top8": cast or [],
        "directors": directors or [],
        "writers": writers or [],
        "creators": creators or [],
        "collection_id": collection_id,
        "collection_name": collection_name,
        "recommendations": recommendations or [],
        "vote_count": votes,
        "vote_average": 8.0,
        "overview": overview,
    }


def _fixture() -> tuple[list[dict], dict[str, dict], dict]:
    library = [
        _title("movie:1", "movie", "Loved Heist", genres=["Thriller"], overview="A crew plans a bank heist.", tmdb_id=1),
        _title("movie:2", "movie", "Heist Cousin", genres=["Thriller"], overview="A crew plans another bank heist.", tmdb_id=2),
        _title("movie:3", "movie", "Farm Film", genres=["Drama"], overview="A quiet family inherits a farm.", tmdb_id=3),
        _title("tv:10", "tv", "Loved Show", genres=["Crime"], overview="A chemistry teacher turns to crime.", tmdb_id=10),
        _title("tv:11", "tv", "Crime Show", genres=["Crime"], overview="A crime drama about a crew.", tmdb_id=11),
        _title("tv:12", "tv", "Comedy Show", genres=["Comedy"], overview="A workplace comedy.", tmdb_id=12),
    ]
    facts = {
        "movie:1": _facts(
            "movie:1", "movie", 1,
            keywords=["heist", "crew"], genres=["Thriller"],
            cast=["Jane Doe"], directors=["Director A"], writers=["Writer A"],
            collection_id=500, collection_name="Heist Collection",
            recommendations=[2], votes=5000, overview="A crew plans a bank heist.",
        ),
        "movie:2": _facts(
            "movie:2", "movie", 2,
            keywords=["heist", "crew"], genres=["Thriller"],
            cast=["Jane Doe"], directors=["Director A"], writers=[],
            collection_id=500, collection_name="Heist Collection",
            recommendations=[1], votes=2000, overview="A crew plans another bank heist.",
        ),
        "movie:3": _facts(
            "movie:3", "movie", 3,
            keywords=["farm"], genres=["Drama"], cast=["Other Actor"],
            votes=50, overview="A quiet family inherits a farm.",
        ),
        "tv:10": _facts(
            "tv:10", "tv", 10,
            keywords=["crime", "teacher"], genres=["Crime"],
            cast=["Show Actor"], creators=["Creator B"],
            collection_id=None, recommendations=[11], votes=8000,
            overview="A chemistry teacher turns to crime.",
        ),
        "tv:11": _facts(
            "tv:11", "tv", 11,
            keywords=["crime", "crew"], genres=["Crime"],
            cast=["Show Actor"], creators=["Creator B"],
            recommendations=[10], votes=3000,
            overview="A crime drama about a crew.",
        ),
        "tv:12": _facts(
            "tv:12", "tv", 12,
            keywords=["office"], genres=["Comedy"], cast=["Funny Actor"],
            votes=20, overview="A workplace comedy.",
        ),
    }
    events = [
        {
            "event_id": "e0", "media_type": "movie", "title_key": "movie:99",
            "episode_key": None, "started_at": "2025-11-20T20:00:00Z",
            "finish_share": 0.9, "source": "playback_reporting",
            "is_tiny": False, "is_autoplay": False, "is_invalid": False,
        },
        {
            "event_id": "e1", "media_type": "movie", "title_key": "movie:1",
            "episode_key": None, "started_at": "2025-12-01T20:00:00Z",
            "finish_share": 0.9, "source": "playback_reporting",
            "is_tiny": False, "is_autoplay": False, "is_invalid": False,
        },
        {
            "event_id": "e2", "media_type": "tv", "title_key": "tv:10",
            "episode_key": "tv:10:item:ep1", "started_at": "2025-12-02T20:00:00Z",
            "finish_share": 0.95, "source": "playback_reporting",
            "is_tiny": False, "is_autoplay": False, "is_invalid": False,
        },
        {
            "event_id": "e3", "media_type": "tv", "title_key": "tv:10",
            "episode_key": "tv:10:item:ep2", "started_at": "2025-12-03T20:00:00Z",
            "finish_share": 0.6, "source": "playback_reporting",
            "is_tiny": False, "is_autoplay": False, "is_invalid": False,
        },
        {
            "event_id": "e4", "media_type": "tv", "title_key": "tv:10",
            "episode_key": "tv:10:item:ep3", "started_at": "2025-12-04T20:00:00Z",
            "finish_share": 0.5, "source": "playback_reporting",
            "is_tiny": False, "is_autoplay": False, "is_invalid": False,
        },
    ]
    payload = {
        "username": "alex",
        "library_titles": library,
        "allowed_title_keys": None,
        "blocked_title_keys": [],
        "viewing": {
            "events": events,
            "titles": {
                "movie:99": {"first_real_start": "2025-11-20T20:00:00Z"},
                "movie:1": {"first_real_start": "2025-12-01T20:00:00Z"},
                "tv:10": {"first_real_start": "2025-12-02T20:00:00Z"},
            },
        },
        "household": {
            "sam": {
                "events": [
                    {
                        "event_id": "speer1", "media_type": "movie", "title_key": "movie:3",
                        "episode_key": None, "started_at": "2025-11-01T20:00:00Z",
                        "finish_share": 0.8, "source": "playback_reporting",
                        "is_tiny": False, "is_autoplay": False, "is_invalid": False,
                    }
                ],
                "titles": {"movie:3": {"first_real_start": "2025-11-01T20:00:00Z"}},
            }
        },
        "tmdb_facts": facts,
        "cutoff_at": "2025-12-10T00:00:00Z",
    }
    return library, facts, payload


def test_profile_weights_follow_engagement_and_decay_formulas() -> None:
    library, facts, _payload = _fixture()
    index = RecipeIndex(library, facts)
    events = [
        {
            "event_id": "m1", "media_type": "movie", "title_key": "movie:1",
            "started_at": "2025-12-01T00:00:00Z", "finish_share": 0.85,
            "is_tiny": False, "is_autoplay": False, "is_invalid": False,
        },
        {
            "event_id": "m2", "media_type": "movie", "title_key": "movie:2",
            "started_at": "2025-12-01T00:00:00Z", "finish_share": 0.6,
            "is_tiny": False, "is_autoplay": False, "is_invalid": False,
        },
        {
            "event_id": "m3", "media_type": "movie", "title_key": "movie:3",
            "started_at": "2025-12-01T00:00:00Z", "finish_share": 0.2,
            "is_tiny": False, "is_autoplay": False, "is_invalid": False,
        },
        {
            "event_id": "t1", "media_type": "tv", "title_key": "tv:10",
            "episode_key": "tv:10:item:1", "started_at": "2025-11-01T00:00:00Z",
            "finish_share": 0.9, "is_tiny": False, "is_autoplay": False, "is_invalid": False,
        },
    ]
    cutoff = 1_765_000_000.0
    weights, mood, watched = _profile_weights(
        index, events, cutoff_ts=cutoff, reference_ts=cutoff
    )
    age_days = (cutoff - 1_765_000_000.0) / 86400.0  # reference equals cutoff below
    # Direct expected values using the event date's age.
    from app.core.v041_scoring import parse_iso_timestamp
    age_movie = (cutoff - parse_iso_timestamp("2025-12-01T00:00:00Z")) / 86400.0
    age_show = (cutoff - parse_iso_timestamp("2025-11-01T00:00:00Z")) / 86400.0
    assert weights[index.index_by_key["movie:1"]] == pytest.approx(
        1.0 * (0.25 + 0.75 * 0.5 ** (age_movie / 60.0))
    )
    assert weights[index.index_by_key["movie:2"]] == pytest.approx(
        0.6 * (0.25 + 0.75 * 0.5 ** (age_movie / 60.0))
    )
    assert weights[index.index_by_key["movie:3"]] < 0
    assert mood[index.index_by_key["movie:1"]] == pytest.approx(0.5 ** (age_movie / 4.0))
    # One finished episode and >21 days quiet -> -0.2 for a show.
    assert weights[index.index_by_key["tv:10"]] < 0
    assert watched == 4


def test_recipe_scores_six_groups_and_ranks_movies_shows_apart() -> None:
    library, facts, payload = _fixture()
    result = score_recipe(payload, username="alex")
    assert result["schema"] == "vanguarr.v041.recipe_result.v1"
    assert result["groups"] == list(RECIPE_GROUPS)
    by_key = {item["title_key"]: item for item in result["titles"]}
    assert set(by_key) == {"movie:2", "movie:3", "tv:11", "tv:12"}
    ranks_by_type = {"movie": [], "tv": []}
    for item in result["titles"]:
        assert set(item["group_contributions"]) == set(RECIPE_GROUPS)
        assert sum(item["group_contributions"].values()) == pytest.approx(item["score"])
        for contribution in item["group_contributions"].values():
            assert -4.0 <= contribution <= 4.0
        assert item["reasons"]
        ranks_by_type[item["media_type"]].append(item["rank"])
    assert sorted(ranks_by_type["movie"]) == [1, 2]
    assert sorted(ranks_by_type["tv"]) == [1, 2]
    # Heist cousin is closer to the liked movie than the farm film on content/people/related.
    assert by_key["movie:2"]["score"] > by_key["movie:3"]["score"]
    assert by_key["movie:2"]["signal_scores"]["related"] > 0
    assert by_key["movie:2"]["signal_scores"]["people"]["people"] > 0
    # Household watched the farm film, so household signal is positive there.
    assert by_key["movie:3"]["signal_scores"]["household"] > 0
    # Both history kinds feed both lists: liked show shares creator with show candidate
    # and keyword 'crew' with movie candidate; liked movie shares keyword with show? check
    # cross-kind influence through people/content on at least one candidate.
    assert by_key["tv:11"]["signal_scores"]["related"] > 0
    assert by_key["tv:11"]["signal_scores"]["people"]["people"] > 0


def test_recipe_excludes_watched_blocked_and_child_restricted_titles() -> None:
    _library, _facts, payload = _fixture()
    result = score_recipe(payload, username="alex")
    by_key = {item["title_key"]: item for item in result["titles"]}
    assert "movie:1" not in by_key  # watched before cutoff
    assert "tv:10" not in by_key

    restricted = dict(payload)
    restricted["allowed_title_keys"] = ["movie:2", "tv:11"]
    restricted["blocked_title_keys"] = ["tv:11"]
    restricted_result = score_recipe(restricted, username="alex")
    assert [item["title_key"] for item in restricted_result["titles"]] == ["movie:2"]

    blocked = dict(payload)
    blocked["blocked_title_keys"] = ["movie:2"]
    blocked_result = score_recipe(blocked, username="alex")
    assert "movie:2" not in {item["title_key"] for item in blocked_result["titles"]}


def test_recipe_works_without_tmdb_facts_and_marks_thin_profiles() -> None:
    library = [
        {**_title("movie:1", "movie", "One", genres=["Thriller"], overview="A bank heist crew."), "community_rating": 7.0},
        {**_title("movie:2", "movie", "Two", genres=["Thriller"], overview="Another bank heist crew."), "community_rating": 8.5},
        {**_title("movie:3", "movie", "Three", genres=["Drama"], overview="A farm family."), "community_rating": 5.0},
    ]
    payload = {
        "username": "alex",
        "library_titles": library,
        "viewing": {
            "events": [
                {
                    "event_id": "e1", "media_type": "movie", "title_key": "movie:1",
                    "started_at": "2025-12-01T20:00:00Z", "finish_share": 0.9,
                    "is_tiny": False, "is_autoplay": False, "is_invalid": False,
                }
            ],
            "titles": {},
        },
        "household": {},
        "tmdb_facts": {},
        "cutoff_at": "2025-12-10T00:00:00Z",
    }
    result = score_recipe(payload, username="alex")
    assert result["thin_profile"] is True
    assert result["starter_list"] is True
    by_key = {item["title_key"]: item for item in result["titles"]}
    assert "movie:1" not in by_key
    assert by_key["movie:2"]["score"] > by_key["movie:3"]["score"]
    assert all(math.isfinite(item["score"]) for item in result["titles"])


def test_household_signal_uses_like_flag_and_30_day_decay() -> None:
    _library, _facts, payload = _fixture()
    result = score_recipe(payload, username="alex")
    household = {item["title_key"]: item["signal_scores"]["household"] for item in result["titles"]}
    assert household["movie:3"] > 0.4
    # A peer's 20% finish is not a like, so it adds nothing.
    peer_dropped = {
        "events": [
            {
                "event_id": "s1", "media_type": "movie", "title_key": "movie:2",
                "started_at": "2025-11-01T20:00:00Z", "finish_share": 0.2,
                "is_tiny": False, "is_autoplay": False, "is_invalid": False,
            }
        ],
        "titles": {},
    }
    payload["household"] = {"sam": peer_dropped}
    result2 = score_recipe(payload, username="alex")
    household2 = {item["title_key"]: item["signal_scores"]["household"] for item in result2["titles"]}
    assert household2["movie:2"] == 0.0


def test_recipe_judge_variant_exists_and_is_visible_in_period_judge() -> None:
    for name in ("RECIPE", "v041_recipe"):
        variant = get_variant(name)
        assert variant.rank_with_context is not None
    assert Settings().scoring_version == "baseline"
    assert Settings(scoring_version="v041_recipe").scoring_version == "v041_recipe"

    export = {
        "schema": "vanguarr.judge.export.v1",
        "exported_at": "2026-01-10T00:00:00Z",
        "users": [
            {
                "username": "alex",
                "history": [
                    {
                        "Id": "movie-1001-a", "Name": "Loved Heist", "Type": "Movie",
                        "ProviderIds": {"Tmdb": "1001"}, "Genres": ["Thriller"],
                        "Overview": "A bank heist.", "UserData": {"LastPlayedDate": "2025-09-01T20:00:00Z"},
                    },
                    {
                        "Id": "movie-1002-b", "Name": "Newly Watched", "Type": "Movie",
                        "ProviderIds": {"Tmdb": "2002"}, "Genres": ["Drama"],
                        "UserData": {"LastPlayedDate": "2026-01-05T20:00:00Z"},
                    },
                ],
                "hearts": [],
            }
        ],
        "library": [
            {
                "Id": "item-1001", "Name": "Loved Heist", "Type": "Movie",
                "ProviderIds": {"Tmdb": "1001"}, "Genres": ["Thriller"],
                "DateCreated": "2020-01-01T00:00:00Z", "Overview": "A bank heist.",
            },
            {
                "Id": "item-2001", "Name": "Heist Cousin", "Type": "Movie",
                "ProviderIds": {"Tmdb": "2001"}, "Genres": ["Thriller"],
                "DateCreated": "2020-01-01T00:00:00Z", "Overview": "Another bank heist.",
            },
            {
                "Id": "item-2002", "Name": "Newly Watched", "Type": "Movie",
                "ProviderIds": {"Tmdb": "2002"}, "Genres": ["Drama"],
                "DateCreated": "2020-01-01T00:00:00Z", "Overview": "A farm story.",
            },
        ],
    }
    report = evaluate_export(
        export,
        variant_names=["baseline", "RECIPE"],
        cutoff_days=(14,),
    )
    assert "RECIPE" in report["variants"]
    assert report["variants"]["RECIPE"]["summary"]["hidden_total"] == report["variants"]["baseline"]["summary"]["hidden_total"]
