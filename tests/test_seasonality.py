"""F3: out-of-season damping for holiday titles (judge variant + recipe rule, off by default)."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pytest

from app.core import seasonality
from app.core.scoring import get_variant
from app.core.settings import DB_MANAGED_SETTING_FIELDS, Settings
from app.core.v041_scoring import score_recipe, score_recipe_for_judge_context_seasonal
from app.judge import evaluate_export

JANUARY = datetime(2026, 1, 15, 12, 0, 0, tzinfo=timezone.utc).timestamp()
DECEMBER = datetime(2025, 12, 15, 12, 0, 0, tzinfo=timezone.utc).timestamp()


def _title(
    key: str,
    media_type: str,
    title: str,
    *,
    genres: list[str] | None = None,
    overview: str = "",
    tmdb_id: int | None = None,
    added: str = "2020-01-01T00:00:00Z",
) -> dict[str, Any]:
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
    collection_id: int | None = None,
    collection_name: str | None = None,
    recommendations: list[int] | None = None,
    votes: int = 1000,
    overview: str = "",
) -> dict[str, Any]:
    return {
        "title_key": key,
        "media_type": media_type,
        "tmdb_id": tmdb_id,
        "keywords": keywords or [],
        "genres": genres or [],
        "cast_top8": cast or [],
        "directors": [],
        "writers": [],
        "creators": [],
        "collection_id": collection_id,
        "collection_name": collection_name,
        "recommendations": recommendations or [],
        "vote_count": votes,
        "vote_average": 8.0,
        "overview": overview,
    }


def _seasonal_fixture() -> tuple[list[dict], dict[str, dict], dict[str, Any]]:
    """Two watched heist films plus a seasonal and a normal candidate with equal signals."""
    library = [
        _title("movie:1", "movie", "Loved Heist", genres=["Thriller"], overview="A crew plans a bank heist.", tmdb_id=1),
        _title("movie:2", "movie", "Heist Two", genres=["Thriller"], overview="A crew plans a second bank heist.", tmdb_id=2),
        _title("movie:3", "movie", "Seen Drama", genres=["Drama"], overview="A quiet family drama.", tmdb_id=3),
        _title("movie:30", "movie", "Christmas Heist", genres=["Thriller"], overview="A crew plans a bank heist at Christmas.", tmdb_id=30),
        _title("movie:31", "movie", "Winter Heist", genres=["Thriller"], overview="A crew plans a bank heist at Christmas.", tmdb_id=31),
        _title("tv:10", "tv", "Loved Show", genres=["Crime"], overview="A chemistry teacher turns to crime.", tmdb_id=10),
        _title("tv:11", "tv", "Crime Show", genres=["Crime"], overview="A crime drama about a crew.", tmdb_id=11),
    ]
    facts = {
        "movie:1": _facts("movie:1", "movie", 1, keywords=["heist", "crew"], genres=["Thriller"], cast=["Jane Doe"], collection_id=500, recommendations=[2], votes=5000, overview="A crew plans a bank heist."),
        "movie:2": _facts("movie:2", "movie", 2, keywords=["heist", "crew"], genres=["Thriller"], cast=["Jane Doe"], collection_id=500, recommendations=[1], votes=4000, overview="A crew plans a second bank heist."),
        "movie:3": _facts("movie:3", "movie", 3, keywords=["farm"], genres=["Drama"], cast=["Drama Actor"], votes=100, overview="A quiet family drama."),
        # Identical signals to movie:31; only the facts keywords/title mark it seasonal.
        "movie:30": _facts("movie:30", "movie", 30, keywords=["christmas", "heist", "crew"], genres=["Thriller"], cast=["Jane Doe"], collection_id=500, recommendations=[1], votes=4000, overview="A crew plans a bank heist at Christmas."),
        "movie:31": _facts("movie:31", "movie", 31, keywords=["heist", "crew"], genres=["Thriller"], cast=["Jane Doe"], collection_id=500, recommendations=[1], votes=4000, overview="A crew plans a bank heist at Christmas."),
        "tv:10": _facts("tv:10", "tv", 10, keywords=["crime", "crew"], genres=["Crime"], cast=["Show Actor"], recommendations=[11], votes=6000, overview="A chemistry teacher turns to crime."),
        "tv:11": _facts("tv:11", "tv", 11, keywords=["crime", "crew"], genres=["Crime"], cast=["Show Actor"], votes=3000, overview="A crime drama about a crew."),
    }
    viewing = {
        "events": [
            {
                "event_id": "e1", "media_type": "movie", "title_key": "movie:1", "episode_key": "movie:1:item:1",
                "started_at": "2025-11-01T20:00:00Z", "finish_share": 0.95, "source": "playback_reporting",
                "is_tiny": False, "is_autoplay": False, "is_invalid": False,
            },
            {
                "event_id": "e2", "media_type": "movie", "title_key": "movie:2", "episode_key": "movie:2:item:2",
                "started_at": "2025-11-02T20:00:00Z", "finish_share": 0.9, "source": "playback_reporting",
                "is_tiny": False, "is_autoplay": False, "is_invalid": False,
            },
            {
                "event_id": "e3", "media_type": "tv", "title_key": "tv:10", "episode_key": "tv:10:item:ep1",
                "started_at": "2025-11-03T20:00:00Z", "finish_share": 0.9, "source": "playback_reporting",
                "is_tiny": False, "is_autoplay": False, "is_invalid": False,
            },
        ],
        "titles": {},
    }
    payload: dict[str, Any] = {
        "library_titles": library,
        "tmdb_facts": facts,
        "viewing": viewing,
        "household": {},
        "allowed_title_keys": None,
        "blocked_title_keys": [],
    }
    return library, facts, payload


def test_seasonality_signal_is_data_driven_from_keywords_genres_and_title_words() -> None:
    assert seasonality.is_seasonal_title({"title": "Christmas Heist"}, {"keywords": ["christmas"]}) is True
    assert seasonality.is_seasonal_title({"title": "A Christmas Story"}, {"keywords": ["family"]}) is True
    assert seasonality.is_seasonal_title({"title": "Holiday Road"}, {"genres": ["Holiday"]}) is True
    assert seasonality.is_seasonal_title({"title": "New Year's Eve Party"}, {"keywords": ["party"]}) is True
    assert seasonality.is_seasonal_title({"title": "Xmas Rush"}, {"keywords": []}) is True
    assert seasonality.is_seasonal_title({"title": "Santa Claus Returns"}, {"keywords": []}) is True
    # Not a title list: ordinary titles are not seasonal.
    assert seasonality.is_seasonal_title({"title": "The Matrix"}, {"keywords": ["heist", "crew"]}) is False
    assert seasonality.is_seasonal_title({"title": "Christmas Story"}, {}) is True
    # Whole words only: a word that merely contains a term does not count.
    assert seasonality.has_seasonal_term("christmassy parade") is False
    assert seasonality.has_seasonal_term("Christmas parade") is True
    assert seasonality.has_seasonal_term("") is False


def test_season_window_is_november_december_and_january_is_out_of_season() -> None:
    assert seasonality.is_in_season(DECEMBER) is True
    assert seasonality.is_in_season(JANUARY) is False
    for month in (2, 3, 6, 7, 10):
        ts = datetime(2026, month, 15, 12, 0, 0, tzinfo=timezone.utc).timestamp()
        assert seasonality.is_in_season(ts) is False
    november = datetime(2025, 11, 1, 0, 0, 0, tzinfo=timezone.utc).timestamp()
    assert seasonality.is_in_season(november) is True
    # Missing date: no out-of-season state, nothing damped.
    assert seasonality.is_in_season(None) is True
    assert seasonality.is_in_season(0) is True


def test_seasonal_penalties_only_hit_seasonal_titles_outside_the_window() -> None:
    titles = [{"title": "Christmas Heist"}, {"title": "The Matrix"}]
    facts = [{"keywords": ["christmas"]}, {"keywords": ["heist"]}]
    assert seasonality.seasonal_penalties(titles, facts, JANUARY) == [
        seasonality.OUT_OF_SEASON_PENALTY,
        0.0,
    ]
    assert seasonality.seasonal_penalties(titles, facts, DECEMBER) == [0.0, 0.0]
    assert seasonality.damp_scores([2.0, 0.5], [1.0, 0.0]) == [1.0, 0.5]


def test_recipe_out_of_season_damping_drops_the_holiday_title_in_january_only() -> None:
    _library, _facts_map, payload = _seasonal_fixture()

    undamped = score_recipe(payload, username="alex", reference_ts=JANUARY)
    by_key_undamped = {item["title_key"]: item for item in undamped["titles"]}
    assert "movie:30" in by_key_undamped and "movie:31" in by_key_undamped
    assert "seasonal_penalty" not in by_key_undamped["movie:30"]
    assert by_key_undamped["movie:30"]["score"] == pytest.approx(by_key_undamped["movie:31"]["score"])
    # Tie broken by key: the Christmas title sits above the identical normal title undamped.
    assert by_key_undamped["movie:30"]["rank"] < by_key_undamped["movie:31"]["rank"]

    january = score_recipe(payload, username="alex", reference_ts=JANUARY, damp_out_of_season=True)
    by_key_january = {item["title_key"]: item for item in january["titles"]}
    assert january["seasonal_damping"] is True
    assert by_key_january["movie:30"]["seasonal_penalty"] == seasonality.OUT_OF_SEASON_PENALTY
    assert by_key_january["movie:30"]["score"] == pytest.approx(
        by_key_undamped["movie:30"]["score"] - seasonality.OUT_OF_SEASON_PENALTY
    )
    assert "seasonal_penalty" not in by_key_january["movie:31"]
    assert by_key_january["movie:31"]["score"] == pytest.approx(by_key_undamped["movie:31"]["score"])
    assert by_key_january["movie:30"]["rank"] > by_key_january["movie:31"]["rank"]

    # In December the same rule changes nothing: the holiday title is in season.
    december = score_recipe(payload, username="alex", reference_ts=DECEMBER, damp_out_of_season=True)
    by_key_december = {item["title_key"]: item for item in december["titles"]}
    assert "seasonal_penalty" not in by_key_december["movie:30"]
    assert by_key_december["movie:30"]["score"] == pytest.approx(by_key_undamped["movie:30"]["score"])
    assert by_key_december["movie:30"]["rank"] == by_key_undamped["movie:30"]["rank"]

    # Default call (product path without the switch) never damps in January.
    default = score_recipe(payload, username="alex", reference_ts=JANUARY)
    assert default == undamped


def test_recipe_out_of_season_damping_also_applies_to_starter_lists() -> None:
    library, facts, payload = _seasonal_fixture()
    thin_viewing = {"events": [], "titles": {}}
    payload["viewing"] = thin_viewing
    undamped = score_recipe(payload, username="alex", reference_ts=JANUARY)
    assert undamped["starter_list"] is True
    by_key_undamped = {item["title_key"]: item for item in undamped["titles"]}
    assert "seasonal_penalty" not in by_key_undamped["movie:30"]

    damped = score_recipe(payload, username="alex", reference_ts=JANUARY, damp_out_of_season=True)
    by_key_damped = {item["title_key"]: item for item in damped["titles"]}
    assert by_key_damped["movie:30"]["seasonal_penalty"] == seasonality.OUT_OF_SEASON_PENALTY
    assert by_key_damped["movie:30"]["score"] == pytest.approx(
        by_key_undamped["movie:30"]["score"] - seasonality.OUT_OF_SEASON_PENALTY
    )
    assert "seasonal_penalty" not in by_key_damped["movie:31"]


def test_seasonal_judge_variant_exists_and_product_switch_defaults_off() -> None:
    variant = get_variant("v041_recipe_seasonal")
    assert variant.rank_with_context is score_recipe_for_judge_context_seasonal
    assert "out-of-season" in variant.description
    assert Settings().seasonal_damping_enabled is False
    assert Settings(seasonal_damping_enabled=True).seasonal_damping_enabled is True
    definitions = {definition.key: definition for definition in DB_MANAGED_SETTING_FIELDS}
    assert definitions["seasonal_damping_enabled"].input_type == "checkbox"
    assert definitions["seasonal_damping_enabled"].group == "Tuning"


def test_period_judge_reports_the_seasonal_variant() -> None:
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
                "Id": "item-2001", "Name": "Christmas Heist", "Type": "Movie",
                "ProviderIds": {"Tmdb": "2001"}, "Genres": ["Thriller"],
                "DateCreated": "2020-01-01T00:00:00Z", "Overview": "A bank heist at Christmas.",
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
        variant_names=["RECIPE", "v041_recipe_seasonal"],
        cutoff_days=(14,),
    )
    assert "v041_recipe_seasonal" in report["variants"]
    assert (
        report["variants"]["v041_recipe_seasonal"]["summary"]["hidden_total"]
        == report["variants"]["RECIPE"]["summary"]["hidden_total"]
    )
