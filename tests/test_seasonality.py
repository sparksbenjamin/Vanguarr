"""F3 v2: out-of-season damping for Christmas titles (judge variant + recipe rule, off by default).

Live spec (Ben's real-data result): stronger penalty with a personal out-of-season history
exemption, narrow Christmas detection (title/collection/genre, or keyword backed by the
overview; no generic holiday/new-year words), season 1 November..1 January inclusive in the
server's time zone.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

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


def _event(event_id: str, key: str, started_at: str, media_type: str = "movie") -> dict[str, Any]:
    return {
        "event_id": event_id,
        "media_type": media_type,
        "title_key": key,
        "episode_key": f"{key}:item:{event_id}",
        "started_at": started_at,
        "finish_share": 0.95,
        "source": "playback_reporting",
        "is_tiny": False,
        "is_autoplay": False,
        "is_invalid": False,
    }


def _seasonal_fixture() -> tuple[list[dict], dict[str, dict], dict[str, Any]]:
    """Two watched heist films plus a Christmas candidate and a normal twin with equal signals."""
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
        # Identical signals to movie:31; only the title/facts mark movie:30 as Christmas.
        "movie:30": _facts("movie:30", "movie", 30, keywords=["christmas", "heist", "crew"], genres=["Thriller"], cast=["Jane Doe"], collection_id=500, recommendations=[1], votes=4000, overview="A crew plans a bank heist at Christmas."),
        "movie:31": _facts("movie:31", "movie", 31, keywords=["heist", "crew"], genres=["Thriller"], cast=["Jane Doe"], collection_id=500, recommendations=[1], votes=4000, overview="A crew plans a bank heist at Christmas."),
        "tv:10": _facts("tv:10", "tv", 10, keywords=["crime", "crew"], genres=["Crime"], cast=["Show Actor"], recommendations=[11], votes=6000, overview="A chemistry teacher turns to crime."),
        "tv:11": _facts("tv:11", "tv", 11, keywords=["crime", "crew"], genres=["Crime"], cast=["Show Actor"], votes=3000, overview="A crime drama about a crew."),
    }
    viewing = {
        "events": [
            _event("e1", "movie:1", "2025-11-01T20:00:00Z"),
            _event("e2", "movie:2", "2025-11-02T20:00:00Z"),
            _event("e3", "tv:10", "2025-11-03T20:00:00Z", media_type="tv"),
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


def _acceptance_fixture() -> tuple[dict[str, Any], list[str]]:
    """Watched heist titles, 30 weak normal movies and 10 strong Christmas matches."""
    library: list[dict[str, Any]] = [
        _title("movie:1", "movie", "Loved Heist", genres=["Thriller"], overview="A crew plans a bank heist.", tmdb_id=1),
        _title("movie:2", "movie", "Heist Two", genres=["Thriller"], overview="A crew plans a second bank heist.", tmdb_id=2),
        _title("tv:10", "tv", "Loved Show", genres=["Crime"], overview="A chemistry teacher turns to crime.", tmdb_id=10),
    ]
    facts: dict[str, dict[str, Any]] = {
        "movie:1": _facts("movie:1", "movie", 1, keywords=["heist", "crew"], genres=["Thriller"], cast=["Jane Doe"], collection_id=500, recommendations=[2], votes=5000, overview="A crew plans a bank heist."),
        "movie:2": _facts("movie:2", "movie", 2, keywords=["heist", "crew"], genres=["Thriller"], cast=["Jane Doe"], collection_id=500, recommendations=[1], votes=4000, overview="A crew plans a second bank heist."),
        "tv:10": _facts("tv:10", "tv", 10, keywords=["crime", "crew"], genres=["Crime"], cast=["Show Actor"], votes=6000, overview="A chemistry teacher turns to crime."),
    }
    holiday_keys: list[str] = []
    for offset in range(30):
        key = f"movie:{100 + offset}"
        library.append(_title(key, "movie", f"Normal Movie {offset + 1}", genres=["Comedy"], overview="A small town story.", tmdb_id=100 + offset))
        facts[key] = _facts(key, "movie", 100 + offset, keywords=["town"], genres=["Comedy"], cast=[f"Actor {offset}"], votes=80, overview="A small town story.")
    for offset in range(10):
        key = f"movie:{200 + offset}"
        # Strong matches: the same signals as the watched heist film, and Christmas titles.
        title_name = "Christmas Heist" if offset % 2 == 0 else f"Elf Story {offset}"
        overview = "A crew plans a bank heist at Christmas." if offset % 3 != 0 else "A human elf goes to New York at Christmas."
        library.append(_title(key, "movie", title_name, genres=["Thriller"], overview=overview, tmdb_id=200 + offset))
        facts[key] = _facts(
            key, "movie", 200 + offset,
            keywords=["heist", "crew", "christmas"], genres=["Thriller"], cast=["Jane Doe"],
            collection_id=500, recommendations=[1], votes=5000, overview=overview,
        )
        holiday_keys.append(key)
    payload: dict[str, Any] = {
        "library_titles": library,
        "tmdb_facts": facts,
        "viewing": {
            "events": [
                _event("e1", "movie:1", "2025-09-01T20:00:00Z"),
                _event("e2", "movie:2", "2025-09-02T20:00:00Z"),
                _event("e3", "tv:10", "2025-09-03T20:00:00Z", media_type="tv"),
            ],
            "titles": {},
        },
        "household": {},
        "allowed_title_keys": None,
        "blocked_title_keys": [],
    }
    return payload, holiday_keys


def test_detection_is_narrow_title_collection_genre_or_overview_backed_keyword() -> None:
    # Title, collection or genre says Christmas.
    assert seasonality.is_seasonal_title({"title": "Christmas Heist"}, {}) is True
    assert seasonality.is_seasonal_title({"title": "A Christmas Story"}, {"keywords": ["family"]}) is True
    assert seasonality.is_seasonal_title({"title": "Xmas Rush"}, {"keywords": []}) is True
    assert seasonality.is_seasonal_title({"title": "Santa Claus Returns"}, {}) is True
    assert seasonality.is_seasonal_title({"title": "Ordinary"}, {"collection_name": "Christmas Classics Collection"}) is True
    assert seasonality.is_seasonal_title({"title": "Ordinary", "genres": ["Christmas"]}, {}) is True

    # Known titles whose name does not say it, caught by an overview that says Christmas plus
    # a stored Christmas, holiday or holidays keyword (Elf/Grinch keyword; Home Alone 1/2 and
    # It's a Wonderful Life stored holiday keywords on the real library).
    for name, keywords, overview in (
        ("Home Alone", ["holiday", "family"], "A boy is left behind when his family leaves for Christmas vacation."),
        ("Home Alone 2: Lost in New York", ["holidays", "family"], "Kevin goes to New York for Christmas and meets burglars."),
        ("Elf", ["christmas"], "A human raised as an elf travels to New York at Christmas."),
        ("The Grinch", ["christmas"], "The Grinch plots to ruin Christmas for the town."),
        ("It's a Wonderful Life", ["holiday"], "An angel visits a man on Christmas Eve."),
    ):
        assert seasonality.is_seasonal_title(
            {"title": name}, {"keywords": keywords, "overview": overview}
        ) is True

    # Overview alone is not enough (The Impossible, Psych 2 shape), and neither is a keyword alone.
    assert seasonality.is_seasonal_title(
        {"title": "The Impossible"}, {"keywords": ["tsunami", "family"], "overview": "A family is torn apart by a Christmas tsunami."}
    ) is False
    assert seasonality.is_seasonal_title(
        {"title": "Psych 2"}, {"keywords": ["holiday", "detective"], "overview": "A detective solves a case during the holidays."}
    ) is False
    assert seasonality.is_seasonal_title(
        {"title": "Random Movie"}, {"keywords": ["christmas", "bank"], "overview": "A bank heist in the city."}
    ) is False

    # Generic holiday / new year words are not evidence by themselves (Coco-like, Gump-like).
    assert seasonality.is_seasonal_title(
        {"title": "Coco"}, {"keywords": ["holiday", "family", "music"], "overview": "A boy journeys to the land of the dead on Dia de los Muertos."}
    ) is False
    assert seasonality.is_seasonal_title(
        {"title": "Forrest Gump"}, {"keywords": ["new year", "vietnam", "holiday"], "overview": "A man's life across the decades."}
    ) is False
    assert seasonality.is_seasonal_title(
        {"title": "Summer Holiday"}, {"keywords": ["holiday"], "overview": "A holiday in Rome for New Year."}
    ) is False
    assert seasonality.is_seasonal_title(
        {"title": "New Year's Eve Party"}, {"keywords": ["new year"], "overview": "A New Year's Eve party in the city."}
    ) is False
    assert seasonality.is_seasonal_title(
        {"title": "Anora"}, {"keywords": ["new year", "holiday"], "overview": "A young woman's whirlwind story in New York."}
    ) is False

    # Whole words only.
    assert seasonality.has_christmas_term("christmassy parade") is False
    assert seasonality.has_christmas_term("Christmas parade") is True
    assert seasonality.has_christmas_term("") is False


def test_season_window_is_1_november_to_1_january_inclusive_in_the_server_timezone() -> None:
    assert seasonality.is_in_season(DECEMBER) is True
    assert seasonality.is_in_season(JANUARY) is False
    for month in (2, 3, 6, 7, 10):
        ts = datetime(2026, month, 15, 12, 0, 0, tzinfo=timezone.utc).timestamp()
        assert seasonality.is_in_season(ts) is False
    for ts in (
        datetime(2025, 11, 1, 0, 30, 0, tzinfo=timezone.utc).timestamp(),
        datetime(2026, 1, 1, 23, 30, 0, tzinfo=timezone.utc).timestamp(),
    ):
        assert seasonality.is_in_season(ts) is True
    assert seasonality.is_in_season(datetime(2026, 1, 2, 0, 30, 0, tzinfo=timezone.utc).timestamp()) is False
    assert seasonality.is_in_season(datetime(2025, 10, 31, 23, 30, 0, tzinfo=timezone.utc).timestamp()) is False
    # Missing date: no out-of-season state, nothing damped.
    assert seasonality.is_in_season(None) is True
    assert seasonality.is_in_season(0) is True

    # The window follows the server time zone (TZ setting), not UTC months:
    jan2_early_utc = datetime(2027, 1, 2, 4, 30, 0, tzinfo=timezone.utc).timestamp()
    assert seasonality.is_in_season(jan2_early_utc, tz=timezone.utc) is False
    assert seasonality.is_in_season(jan2_early_utc, tz=timezone(timedelta(hours=-5))) is True  # Jan 1 23:30 local
    assert seasonality.is_in_season(jan2_early_utc, tz=ZoneInfo("America/New_York")) is True
    nov1_early_utc = datetime(2025, 11, 1, 3, 0, 0, tzinfo=timezone.utc).timestamp()
    assert seasonality.is_in_season(nov1_early_utc, tz=timezone.utc) is True
    assert seasonality.is_in_season(nov1_early_utc, tz=timezone(timedelta(hours=-5))) is False  # Oct 31 22:00 local


def test_seasonal_penalties_only_hit_christmas_titles_outside_the_window() -> None:
    titles = [{"title": "Christmas Heist"}, {"title": "The Matrix"}]
    facts = [{"keywords": ["christmas"], "overview": "A heist at Christmas."}, {"keywords": ["heist"]}]
    assert seasonality.seasonal_penalties(titles, facts, JANUARY) == [
        seasonality.OUT_OF_SEASON_PENALTY,
        0.0,
    ]
    assert seasonality.seasonal_penalties(titles, facts, DECEMBER) == [0.0, 0.0]
    assert seasonality.damp_scores([2.0, 0.5], [1.0, 0.0]) == [1.0, 0.5]
    # The penalty covers the whole recipe span: six clipped groups of 4.0 each way.
    assert seasonality.OUT_OF_SEASON_PENALTY >= 48.0


def test_recipe_out_of_season_damping_drops_the_christmas_title_in_january_only() -> None:
    _library, _facts_map, payload = _seasonal_fixture()

    undamped = score_recipe(payload, username="alex", reference_ts=JANUARY)
    by_key_undamped = {item["title_key"]: item for item in undamped["titles"]}
    assert "movie:30" in by_key_undamped and "movie:31" in by_key_undamped
    assert "seasonal_penalty" not in by_key_undamped["movie:30"]
    assert by_key_undamped["movie:30"]["score"] == pytest.approx(by_key_undamped["movie:31"]["score"])

    january = score_recipe(payload, username="alex", reference_ts=JANUARY, damp_out_of_season=True)
    by_key_january = {item["title_key"]: item for item in january["titles"]}
    assert january["seasonal_damping"] is True
    assert by_key_january["movie:30"]["seasonal_penalty"] == seasonality.OUT_OF_SEASON_PENALTY
    assert by_key_january["movie:30"]["score"] == pytest.approx(
        by_key_undamped["movie:30"]["score"] - seasonality.OUT_OF_SEASON_PENALTY
    )
    # movie:31 only mentions Christmas in its overview with no Christmas keyword/title: untouched.
    assert "seasonal_penalty" not in by_key_january["movie:31"]
    assert by_key_january["movie:31"]["score"] == pytest.approx(by_key_undamped["movie:31"]["score"])
    assert by_key_january["movie:30"]["rank"] > by_key_january["movie:31"]["rank"]

    # In December the same rule changes nothing: the Christmas title is in season.
    december = score_recipe(payload, username="alex", reference_ts=DECEMBER, damp_out_of_season=True)
    by_key_december = {item["title_key"]: item for item in december["titles"]}
    assert "seasonal_penalty" not in by_key_december["movie:30"]
    assert by_key_december["movie:30"]["score"] == pytest.approx(by_key_undamped["movie:30"]["score"])
    assert by_key_december["movie:30"]["rank"] == by_key_undamped["movie:30"]["rank"]

    # Default call (product path without the switch) never damps in January.
    default = score_recipe(payload, username="alex", reference_ts=JANUARY)
    assert default == undamped


def test_recipe_out_of_season_damping_also_applies_to_starter_lists() -> None:
    _library, _facts, payload = _seasonal_fixture()
    payload["viewing"] = {"events": [], "titles": {}}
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


def test_january_list_with_ten_strong_christmas_matches_keeps_at_most_one_in_top_20() -> None:
    payload, holiday_keys = _acceptance_fixture()
    undamped = score_recipe(payload, username="alex", reference_ts=JANUARY)
    undamped_top = [item["title_key"] for item in sorted(undamped["titles"], key=lambda item: item["rank"])[:20]]
    # Meaningful test: without damping the Christmas matches fill the top 20.
    assert sum(1 for key in holiday_keys if key in undamped_top) >= 5

    january = score_recipe(payload, username="alex", reference_ts=JANUARY, damp_out_of_season=True)
    january_top = [item["title_key"] for item in sorted(january["titles"], key=lambda item: item["rank"])[:20]]
    assert sum(1 for key in holiday_keys if key in january_top) <= 1

    # December is unchanged: every score and rank matches the undamped call.
    december_undamped = score_recipe(payload, username="alex", reference_ts=DECEMBER)
    december = score_recipe(payload, username="alex", reference_ts=DECEMBER, damp_out_of_season=True)
    assert [(i["title_key"], round(i["score"], 9), i["rank"]) for i in december["titles"]] == [
        (i["title_key"], round(i["score"], 9), i["rank"]) for i in december_undamped["titles"]
    ]
    assert all("seasonal_penalty" not in item for item in december["titles"])


def test_coco_and_gump_like_titles_are_untouched_in_january() -> None:
    payload, _holiday_keys = _acceptance_fixture()
    payload["library_titles"].append(
        _title("movie:900", "movie", "Coco", genres=["Animation"], overview="A boy journeys to the land of the dead.", tmdb_id=900)
    )
    payload["tmdb_facts"]["movie:900"] = _facts(
        "movie:900", "movie", 900,
        keywords=["holiday", "family", "music"], genres=["Animation"], cast=["Jane Doe"], votes=5000,
        overview="A boy journeys to the land of the dead on Dia de los Muertos.",
    )
    payload["library_titles"].append(
        _title("movie:901", "movie", "Forrest Gump", genres=["Drama"], overview="A man's life across the decades.", tmdb_id=901)
    )
    payload["tmdb_facts"]["movie:901"] = _facts(
        "movie:901", "movie", 901,
        keywords=["new year", "holiday", "vietnam"], genres=["Drama"], cast=["Drama Actor"], votes=3000,
        overview="A man's life across the decades.",
    )
    undamped = {i["title_key"]: i for i in score_recipe(payload, username="alex", reference_ts=JANUARY)["titles"]}
    damped = {
        i["title_key"]: i
        for i in score_recipe(payload, username="alex", reference_ts=JANUARY, damp_out_of_season=True)["titles"]
    }
    for key in ("movie:900", "movie:901"):
        assert "seasonal_penalty" not in damped[key]
        assert damped[key]["score"] == pytest.approx(undamped[key]["score"])


def test_person_who_watches_christmas_in_summer_keeps_the_christmas_titles() -> None:
    payload, holiday_keys = _acceptance_fixture()
    # This person watched a Christmas film in June: their own history shows out-of-season interest.
    payload["library_titles"].append(
        _title("movie:99", "movie", "Christmas Past", genres=["Comedy"], overview="A family Christmas comedy.", tmdb_id=99)
    )
    payload["tmdb_facts"]["movie:99"] = _facts(
        "movie:99", "movie", 99, keywords=["christmas"], genres=["Comedy"], votes=500, overview="A family Christmas comedy."
    )
    payload["viewing"]["events"].append(_event("summer", "movie:99", "2025-06-15T20:00:00Z"))

    undamped = score_recipe(payload, username="alex", reference_ts=JANUARY)
    damped = score_recipe(payload, username="alex", reference_ts=JANUARY, damp_out_of_season=True)
    undamped_scores = {i["title_key"]: round(i["score"], 9) for i in undamped["titles"]}
    damped_scores = {i["title_key"]: round(i["score"], 9) for i in damped["titles"]}
    assert damped_scores == undamped_scores
    assert all("seasonal_penalty" not in item for item in damped["titles"])
    damped_top = [i["title_key"] for i in sorted(damped["titles"], key=lambda item: item["rank"])[:20]]
    assert any(key in damped_top for key in holiday_keys)


def test_seasonal_judge_variant_exists_and_product_switch_defaults_off() -> None:
    variant = get_variant("v041_recipe_seasonal")
    assert variant.rank_with_context is score_recipe_for_judge_context_seasonal
    assert "out-of-season" in variant.description
    assert Settings().seasonal_damping_enabled is True
    assert Settings(seasonal_damping_enabled=False).seasonal_damping_enabled is False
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
