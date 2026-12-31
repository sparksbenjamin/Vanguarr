import json

import pytest

from app.core.v041_replay import V041ReplayRefused, evaluate_v041_replay
from app.judge import _build_parser, main


def _event(
    event_id: str,
    title_key: str,
    started_at: str,
    *,
    media_type: str = "movie",
    share: float = 0.9,
    episode_key: str | None = None,
    source: str = "playback_reporting",
) -> dict:
    return {
        "event_id": event_id,
        "media_type": media_type,
        "title_key": title_key,
        "episode_key": episode_key if episode_key is not None else f"{title_key}:item:{event_id}",
        "started_at": started_at,
        "finish_share": share,
        "source": source,
        "is_tiny": False,
        "is_autoplay": False,
        "is_invalid": False,
    }


def _title(
    key: str,
    media_type: str,
    title: str,
    tmdb_id: int,
    *,
    genres: list[str],
    overview: str,
    added: str | None = "2020-01-01T00:00:00Z",
) -> dict:
    return {
        "title_key": key,
        "media_type": media_type,
        "tmdb_id": tmdb_id,
        "title": title,
        "genres": genres,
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
    keywords: list[str],
    cast: list[str],
    collection_id: int | None = None,
    recommendations: list[int] | None = None,
    votes: int = 1000,
    genres: list[str] | None = None,
    overview: str = "",
) -> dict:
    return {
        "title_key": key,
        "media_type": media_type,
        "tmdb_id": tmdb_id,
        "keywords": keywords,
        "genres": genres or [],
        "cast_top8": cast,
        "directors": [],
        "writers": [],
        "creators": [],
        "collection_id": collection_id,
        "collection_name": None,
        "recommendations": recommendations or [],
        "vote_count": votes,
        "vote_average": 8.0,
        "overview": overview,
    }


def _export() -> dict:
    library = [
        _title("movie:1", "movie", "Liked Heist", 1, genres=["Thriller"], overview="A crew plans a bank heist."),
        _title("movie:2", "movie", "Liked Heist Two", 2, genres=["Thriller"], overview="A crew plans another bank heist."),
        _title("movie:3", "movie", "Seen Drama", 3, genres=["Drama"], overview="A quiet family drama."),
        _title("movie:4", "movie", "Target Heist", 4, genres=["Thriller"], overview="A crew plans a final bank heist.", added="2026-01-06T00:00:00Z"),
        _title("movie:5", "movie", "Unrelated Farm", 5, genres=["Drama"], overview="A quiet family inherits a farm."),
        _title("movie:6", "movie", "Heist Third", 6, genres=["Thriller"], overview="A crew pulls a heist in Paris."),
        _title("movie:7", "movie", "Missing Date", 7, genres=["Thriller"], overview="A heist with no date.", added=None),
        _title("tv:10", "tv", "Liked Show", 10, genres=["Crime"], overview="A crime drama about a crew."),
        _title("tv:11", "tv", "Target Show", 11, genres=["Crime"], overview="A crime drama about a heist crew."),
        _title("tv:12", "tv", "Other Show", 12, genres=["Comedy"], overview="A workplace comedy."),
        _title("tv:13", "tv", "Crime Neighbour", 13, genres=["Crime"], overview="A crime drama about a crew."),
    ]
    # Enough unrelated library titles that a healthy replay has a realistic candidate pool
    # (median >= 50); the tiny fixture is exercised separately for the refusal guard.
    for index in range(200, 275):
        library.append(
            _title(
                f"movie:{index}",
                "movie",
                f"Filler Movie {index}",
                index,
                genres=["Documentary"],
                overview="A quiet documentary about ordinary life.",
            )
        )
        library.append(
            _title(
                f"tv:{index}",
                "tv",
                f"Filler Show {index}",
                index,
                genres=["Documentary"],
                overview="A quiet documentary series about ordinary life.",
            )
        )
    facts = {
        "movie:1": _facts("movie:1", "movie", 1, keywords=["heist", "crew"], cast=["Jane Doe"], collection_id=500, recommendations=[2], votes=5000, genres=["Thriller"], overview="A crew plans a bank heist."),
        "movie:2": _facts("movie:2", "movie", 2, keywords=["heist", "crew"], cast=["Jane Doe"], collection_id=500, recommendations=[1], votes=4000, genres=["Thriller"], overview="A crew plans another bank heist."),
        "movie:3": _facts("movie:3", "movie", 3, keywords=["farm"], cast=["Drama Actor"], votes=100, genres=["Drama"], overview="A quiet family drama."),
        "movie:4": _facts("movie:4", "movie", 4, keywords=["heist", "crew"], cast=["Jane Doe"], collection_id=500, recommendations=[6], votes=3000, genres=["Thriller"], overview="A crew plans a final bank heist."),
        "movie:5": _facts("movie:5", "movie", 5, keywords=["farm"], cast=["Other Actor"], votes=30, genres=["Drama"], overview="A quiet family inherits a farm."),
        "movie:6": _facts("movie:6", "movie", 6, keywords=["heist", "paris"], cast=["Jane Doe"], collection_id=500, recommendations=[4], votes=2000, genres=["Thriller"], overview="A crew pulls a heist in Paris."),
        "movie:7": _facts("movie:7", "movie", 7, keywords=["heist"], cast=["Jane Doe"], votes=50, genres=["Thriller"], overview="A heist with no date."),
        "tv:10": _facts("tv:10", "tv", 10, keywords=["crime", "crew"], cast=["Show Actor"], recommendations=[13], votes=8000, genres=["Crime"], overview="A crime drama about a crew."),
        "tv:11": _facts("tv:11", "tv", 11, keywords=["crime", "crew"], cast=["Show Actor"], recommendations=[13], votes=6000, genres=["Crime"], overview="A crime drama about a heist crew."),
        "tv:12": _facts("tv:12", "tv", 12, keywords=["office"], cast=["Funny Actor"], votes=20, genres=["Comedy"], overview="A workplace comedy."),
        "tv:13": _facts("tv:13", "tv", 13, keywords=["crime", "crew"], cast=["Show Actor"], recommendations=[10], votes=4000, genres=["Crime"], overview="A crime drama about a crew."),
    }
    alex_events = [
        _event("m1", "movie:1", "2025-12-01T20:00:00Z"),
        _event("m2", "movie:2", "2025-12-02T20:00:00Z"),
        _event("m3", "movie:3", "2025-12-03T20:00:00Z", share=0.85),
        _event("tv1a", "tv:10", "2025-12-04T20:00:00Z", media_type="tv", share=0.95, episode_key="tv:10:item:ep1"),
        _event("tv1b", "tv:10", "2025-12-05T20:00:00Z", media_type="tv", share=0.9, episode_key="tv:10:item:ep2"),
        _event("t1", "movie:4", "2026-01-05T20:00:00Z", share=0.9),
        _event("tv2a", "tv:11", "2026-01-06T20:00:00Z", media_type="tv", share=0.9, episode_key="tv:11:item:ep1"),
        _event("tv2b", "tv:11", "2026-01-07T20:00:00Z", media_type="tv", share=0.9, episode_key="tv:11:item:ep2"),
    ]
    kid_events = list(alex_events)
    thin_events = [
        _event("thin1", "movie:4", "2026-01-05T20:00:00Z", share=0.9),
    ]
    sam_events = [
        _event("s1", "movie:6", "2025-12-15T20:00:00Z", share=0.85),
        _event("s2", "movie:4", "2026-01-04T20:00:00Z", share=0.85),
    ]
    users = [
        {
            "username": "alex",
            "allowed_title_keys": None,
            "blocked_title_keys": [],
            "hearts": [],
            "viewing": {
                "events": alex_events,
                "titles": {
                    "movie:1": {"first_real_start": "2025-12-01T20:00:00Z"},
                    "movie:2": {"first_real_start": "2025-12-02T20:00:00Z"},
                    "movie:3": {"first_real_start": "2025-12-03T20:00:00Z"},
                    "movie:4": {"first_real_start": "2026-01-05T20:00:00Z"},
                    "tv:10": {"first_real_start": "2025-12-04T20:00:00Z"},
                    "tv:11": {"first_real_start": "2026-01-06T20:00:00Z"},
                },
            },
        },
        {
            "username": "kid",
            "allowed_title_keys": ["movie:4", "movie:5", "tv:11", "tv:12"],
            "blocked_title_keys": [],
            "hearts": [],
            "viewing": {"events": kid_events, "titles": {}},
        },
        {
            "username": "thin",
            "allowed_title_keys": None,
            "blocked_title_keys": [],
            "hearts": [],
            "viewing": {"events": thin_events, "titles": {}},
        },
    ]
    return {
        "schema": "vanguarr.v041.judge_export.v1",
        "generated_at": "2026-01-10T00:00:00Z",
        "library_titles": library,
        "users": users,
        "household_viewing": {
            "sam": {"events": sam_events, "titles": {}},
        },
        "tmdb_facts": facts,
    }


def _tiny_candidates_export() -> dict:
    library = [
        _title("movie:1", "movie", "Seen One", 1, genres=["Thriller"], overview="A heist crew."),
        _title("movie:2", "movie", "Seen Two", 2, genres=["Thriller"], overview="A heist crew."),
        _title("movie:3", "movie", "Seen Three", 3, genres=["Thriller"], overview="A heist crew."),
        _title("movie:4", "movie", "Tiny Target Movie", 4, genres=["Thriller"], overview="A heist crew."),
        _title("tv:10", "tv", "Tiny Seen Show", 10, genres=["Crime"], overview="A crime crew."),
        _title(
            "tv:11",
            "tv",
            "Tiny Target Show",
            11,
            genres=["Crime"],
            overview="A crime crew.",
            added="2026-01-06T00:00:00Z",
        ),
    ]
    events = [
        _event("m1", "movie:1", "2025-12-01T20:00:00Z"),
        _event("m2", "movie:2", "2025-12-02T20:00:00Z"),
        _event("m3", "movie:3", "2025-12-03T20:00:00Z"),
        _event("t4", "movie:4", "2026-01-05T20:00:00Z"),
        _event("tv10a", "tv:10", "2025-12-04T20:00:00Z", media_type="tv", episode_key="tv:10:item:ep1"),
        _event("tv10b", "tv:10", "2025-12-05T20:00:00Z", media_type="tv", episode_key="tv:10:item:ep2"),
        _event("tv11a", "tv:11", "2026-01-06T20:00:00Z", media_type="tv", episode_key="tv:11:item:ep1"),
        _event("tv11b", "tv:11", "2026-01-07T20:00:00Z", media_type="tv", episode_key="tv:11:item:ep2"),
    ]
    return {
        "schema": "vanguarr.v041.judge_export.v1",
        "generated_at": "2026-01-10T00:00:00Z",
        "library_titles": library,
        "users": [
            {
                "username": "alex",
                "allowed_title_keys": None,
                "blocked_title_keys": [],
                "hearts": [],
                "viewing": {"events": events, "titles": {}},
            }
        ],
        "household_viewing": {},
        "tmdb_facts": {},
    }


def _mostly_missing_dates_export() -> dict:
    export = _export()
    for index in range(300, 450):
        export["library_titles"].append(
            _title(
                f"movie:{index}",
                "movie",
                f"Undated Movie {index}",
                index,
                genres=["Documentary"],
                overview="An undated documentary.",
                added=None,
            )
        )
        export["library_titles"].append(
            _title(
                f"tv:{index}",
                "tv",
                f"Undated Show {index}",
                index,
                genres=["Documentary"],
                overview="An undated documentary series.",
                added=None,
            )
        )
    return export


def test_replay_ranks_day_by_day_movies_and_shows_apart_with_prototype_fields() -> None:
    export = _export()
    report = evaluate_v041_replay(
        export,
        bootstrap_samples=200,
        include_targets=True,
    )
    assert report["schema"] == "vanguarr.v041.replay.v1"
    assert report["together"]["variants"]["RECIPE"]["median_candidates"] >= 50
    assert report["together"]["chance"]["top20"] < report["together"]["targets"]
    assert report["movie"]["targets"] == 2  # alex + kid target movie:4
    assert report["tv"]["targets"] == 3  # alex tv:10/tv:11 + kid tv:11 (kid tv:10 inaccessible)
    assert report["together"]["targets"] == 5
    assert report["sample_sizes"]["people"] == 2
    assert report["library_missing_added_date"] == 1
    assert any("library_added_at" in warning for warning in report["warnings"])

    for kind in ("movie", "tv", "together"):
        section = report[kind]
        assert section["variants"]["RECIPE"]["targets"] == section["targets"]
        assert section["variants"]["today"]["targets"] == section["targets"]
        assert "chance" in section
        assert section["variants"]["RECIPE"]["top20"] >= section["variants"]["today"]["top20"]
        assert "gain_vs_today_top20_ci95" in section["variants"]["RECIPE"]
    assert report["together"]["variants"]["RECIPE"]["top20"] >= 1
    assert "targets" in report
    assert all("target_key" not in row for row in report["targets"])
    # Target movie4 was added after its cutoff and still counted in the candidate set.
    assert report["movie"]["re_added_later"] == 2
    # Kid's allowed set removes movie6 and the other inaccessible titles.
    target_rows = [row for row in report["targets"] if row["username"] == "kid"]
    assert target_rows
    assert all(row["candidate_count"] < 4 for row in target_rows)
    # Early targets (and the thin user) are skipped while fewer than 3 titles were seen.
    assert report["together"]["skipped"]["thin_profile"] >= 1
    assert all(row["username"] != "thin" for row in report["targets"])


def test_replay_refuses_tiny_candidate_pool_and_perfect_chance() -> None:
    export = _tiny_candidates_export()
    with pytest.raises(V041ReplayRefused) as excinfo:
        evaluate_v041_replay(export, bootstrap_samples=50)
    message = str(excinfo.value)
    assert "V-041 replay refused (meaningless run)" in message
    assert "median candidate count is tiny" in message
    assert "1.0 candidates per target" in message
    assert "minimum 50" in message
    assert "chance top20 is perfect" in message
    assert "library_titles=6" in message
    assert "targets=3" in message
    assert "median_candidates=1.0" in message
    assert "chance_top20=3.0/3" in message


def test_replay_refuses_when_most_added_dates_are_missing() -> None:
    export = _mostly_missing_dates_export()
    with pytest.raises(V041ReplayRefused) as excinfo:
        evaluate_v041_replay(export, bootstrap_samples=50)
    message = str(excinfo.value)
    assert "most library added dates are missing" in message
    assert "301 of 461" in message
    assert "missing_added_dates=301/461" in message
    assert "median candidate count is tiny" not in message
    assert "chance top20 is perfect" not in message


def test_replay_cli_refuses_degenerate_run_and_emits_no_report(tmp_path, capsys) -> None:
    export_path = tmp_path / "degenerate-v041-export.json"
    export_path.write_text(json.dumps(_tiny_candidates_export()), encoding="utf-8")
    output_path = tmp_path / "report.json"
    exit_code = main(
        [
            "replay-v041",
            "--export",
            str(export_path),
            "--output",
            str(output_path),
        ]
    )
    captured = capsys.readouterr()
    assert exit_code == 1
    assert not output_path.exists()
    assert captured.out == ""
    assert "V-041 replay refused (meaningless run)" in captured.err
    assert "median candidate count is tiny" in captured.err
    assert "chance top20 is perfect" in captured.err


def test_replay_default_report_is_privacy_safe_and_deterministic() -> None:
    export = _export()
    first = evaluate_v041_replay(export, bootstrap_samples=100)
    second = evaluate_v041_replay(export, bootstrap_samples=100)
    assert first == second
    assert "targets" not in first
    rendered = json.dumps(first)
    assert "Target Heist" not in rendered
    assert "movie:4" not in rendered


def test_replay_offers_the_seasonal_variant_with_dated_damping() -> None:
    export = _export()
    # The January target movie:4 is a Christmas title (christmas keyword backed by the
    # overview): out of season at its 5 January cutoff, so the seasonal variant damps it.
    export["tmdb_facts"]["movie:4"]["keywords"] = ["heist", "crew", "christmas"]
    export["tmdb_facts"]["movie:4"]["overview"] = "A crew plans a final bank heist at Christmas."

    base = evaluate_v041_replay(
        export, variants=("RECIPE",), bootstrap_samples=20, include_targets=True
    )
    seasonal = evaluate_v041_replay(
        export, variants=("v041_recipe_seasonal",), bootstrap_samples=20, include_targets=True
    )
    assert "v041_recipe_seasonal" in seasonal["together"]["variants"]
    assert "v041_recipe_seasonal" not in base["together"]["variants"]
    assert "v041_recipe_seasonal" in seasonal["variants_requested"]
    assert (
        seasonal["together"]["variants"]["v041_recipe_seasonal"]["targets"]
        == seasonal["together"]["variants"]["RECIPE"]["targets"]
    )
    base_rows = {
        (row["username"], row["title_key"]): row for row in base["targets"]
    }
    seasonal_rows = {
        (row["username"], row["title_key"]): row for row in seasonal["targets"]
    }
    assert set(base_rows) == set(seasonal_rows)
    assert all("place_v041_recipe_seasonal" in row for row in seasonal["targets"])
    # The damped holiday target ranks strictly lower than it does for plain RECIPE.
    holiday_target = seasonal_rows[("alex", "movie:4")]
    assert holiday_target["place_v041_recipe_seasonal"] > holiday_target["place_RECIPE"]
    # Non-seasonal targets keep their place in January, and nothing breaks the ranking.
    assert seasonal_rows[("alex", "tv:11")]["place_v041_recipe_seasonal"] == seasonal_rows[("alex", "tv:11")]["place_RECIPE"]
    for row in seasonal["targets"]:
        assert row["place_v041_recipe_seasonal"] >= 0

    # In December the same rule sees the holiday title in season and changes nothing: the
    # December target tv:10 (cutoff 4 December) marked seasonal keeps its RECIPE place.
    december_export = _export()
    december_export["tmdb_facts"]["tv:10"]["keywords"] = ["crime", "crew", "christmas"]
    december_export["tmdb_facts"]["tv:10"]["overview"] = "A crime drama about a crew at Christmas."
    december_rows = {
        (row["username"], row["title_key"]): row
        for row in evaluate_v041_replay(
            december_export,
            variants=("v041_recipe_seasonal",),
            bootstrap_samples=20,
            include_targets=True,
        )["targets"]
    }
    december_target = december_rows[("alex", "tv:10")]
    assert december_target["place_v041_recipe_seasonal"] == december_target["place_RECIPE"]

    with pytest.raises(ValueError):
        evaluate_v041_replay(export, variants=("v041_recipe_unknown",))

    parser = _build_parser()
    parsed = parser.parse_args(
        ["replay-v041", "--export", "export.json", "--variants", "v041_recipe_seasonal"]
    )
    assert parsed.variants == "v041_recipe_seasonal"


def test_replay_seasonal_exemption_when_person_watches_christmas_out_of_season() -> None:
    export = _export()
    export["tmdb_facts"]["movie:4"]["keywords"] = ["heist", "crew", "christmas"]
    export["tmdb_facts"]["movie:4"]["overview"] = "A crew plans a final bank heist at Christmas."
    # Alex watched a Christmas film in June: their own history shows out-of-season interest,
    # so the seasonal variant does not damp their January target.
    export["tmdb_facts"]["movie:6"]["keywords"] = ["heist", "paris", "christmas"]
    export["tmdb_facts"]["movie:6"]["overview"] = "A crew pulls a heist in Paris at Christmas."
    export["users"][0]["viewing"]["events"].append(
        _event("summer-christmas", "movie:6", "2025-06-15T20:00:00Z", share=0.9)
    )
    rows = {
        (row["username"], row["title_key"]): row
        for row in evaluate_v041_replay(
            export,
            variants=("v041_recipe_seasonal",),
            bootstrap_samples=20,
            include_targets=True,
        )["targets"]
    }
    exempt_target = rows[("alex", "movie:4")]
    assert exempt_target["place_v041_recipe_seasonal"] == exempt_target["place_RECIPE"]


def test_replay_cli_parser_accepts_v041_replay_command() -> None:
    parser = _build_parser()
    parsed = parser.parse_args(
        [
            "replay-v041",
            "--export",
            "v041-export.json",
            "--variants",
            "RECIPE",
            "--bootstrap-samples",
            "100",
        ]
    )
    assert parsed.command == "replay-v041"
    assert parsed.bootstrap_samples == 100
    assert parsed.variants == "RECIPE"
