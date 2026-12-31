import json

from app.core.v041_replay import evaluate_v041_replay
from app.judge import _build_parser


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


def test_replay_ranks_day_by_day_movies_and_shows_apart_with_prototype_fields() -> None:
    export = _export()
    report = evaluate_v041_replay(
        export,
        bootstrap_samples=200,
        include_targets=True,
    )
    assert report["schema"] == "vanguarr.v041.replay.v1"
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


def test_replay_default_report_is_privacy_safe_and_deterministic() -> None:
    export = _export()
    first = evaluate_v041_replay(export, bootstrap_samples=100)
    second = evaluate_v041_replay(export, bootstrap_samples=100)
    assert first == second
    assert "targets" not in first
    rendered = json.dumps(first)
    assert "Target Heist" not in rendered
    assert "movie:4" not in rendered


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
