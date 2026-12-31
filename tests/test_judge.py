import asyncio
import json
import math

import pytest

import app.api.llm as llm_module
import app.judge as judge_module
from app.judge import evaluate_export, evaluate_export_file, _list_metrics


def _library_item(
    media_type: str,
    title: str,
    tmdb_id: int,
    genres: list[str],
    *,
    year: int = 2020,
    rating: float = 7.8,
) -> dict:
    return {
        "Id": f"item-{media_type}-{tmdb_id}",
        "Name": title,
        "Type": "Movie" if media_type == "movie" else "Series",
        "ProviderIds": {"Tmdb": str(tmdb_id)},
        "Genres": genres,
        "CommunityRating": rating,
        "ProductionYear": year,
        "PremiereDate": f"{year}-05-01T00:00:00.0000000Z",
        "Overview": f"{title} overview.",
    }


def _history_item(
    media_type: str,
    title: str,
    tmdb_id: int,
    genres: list[str],
    when: str,
    *,
    episode_name: str | None = None,
) -> dict:
    if media_type == "tv":
        return {
            "Id": f"episode-{tmdb_id}-{when}",
            "Name": episode_name or f"{title} episode",
            "SeriesName": title,
            "Type": "Episode",
            "ProviderIds": {"Tmdb": str(tmdb_id)},
            "Genres": genres,
            "CommunityRating": 7.8,
            "ProductionYear": 2020,
            "UserData": {"LastPlayedDate": when},
        }
    return {
        "Id": f"movie-{tmdb_id}-{when}",
        "Name": title,
        "Type": "Movie",
        "ProviderIds": {"Tmdb": str(tmdb_id)},
        "Genres": genres,
        "CommunityRating": 7.8,
        "ProductionYear": 2020,
        "UserData": {"LastPlayedDate": when},
    }


def _heart_item(media_type: str, title: str, tmdb_id: int, genres: list[str]) -> dict:
    return {
        "Id": f"heart-{media_type}-{tmdb_id}",
        "Name": title,
        "Type": "Movie" if media_type == "movie" else "Series",
        "ProviderIds": {"Tmdb": str(tmdb_id)},
        "Genres": genres,
        "CommunityRating": 8.0,
        "ProductionYear": 2021,
    }


def _synthetic_household() -> dict:
    library = [
        _library_item("movie", "Old Drama One", 1001, ["Drama"]),
        _library_item("movie", "Old Drama Two", 1002, ["Drama"]),
        _library_item("movie", "New Drama", 1003, ["Drama", "Thriller"]),
        _library_item("movie", "December Movie", 1004, ["Comedy"]),
        _library_item("movie", "November Movie", 1005, ["Action"]),
        _library_item("movie", "Unseen Movie A", 1006, ["Drama"]),
        _library_item("movie", "Unseen Movie B", 1007, ["Sci-Fi"]),
        _library_item("tv", "Old Show", 2001, ["Drama"]),
        _library_item("tv", "New Show", 2002, ["Drama", "Crime"]),
        _library_item("tv", "Sitcom Show", 2003, ["Comedy"]),
        _library_item("tv", "Unseen Show", 2004, ["Sci-Fi"]),
    ]
    alex_history = [
        _history_item("movie", "Old Drama One", 1001, ["Drama"], "2025-09-01T20:00:00Z"),
        _history_item("movie", "Old Drama Two", 1002, ["Drama"], "2025-09-02T20:00:00Z"),
        _history_item("tv", "Old Show", 2001, ["Drama"], "2025-09-03T20:00:00Z", episode_name="Ep 1"),
        _history_item("tv", "Old Show", 2001, ["Drama"], "2025-09-04T20:00:00Z", episode_name="Ep 2"),
        _history_item("movie", "New Drama", 1003, ["Drama", "Thriller"], "2026-01-05T20:00:00Z"),
        _history_item("movie", "December Movie", 1004, ["Comedy"], "2025-12-15T20:00:00Z"),
        _history_item("movie", "November Movie", 1005, ["Action"], "2025-11-01T20:00:00Z"),
        _history_item("tv", "New Show", 2002, ["Drama", "Crime"], "2026-01-08T20:00:00Z", episode_name="Ep 1"),
    ]
    sam_history = [
        _history_item("tv", "Old Show", 2001, ["Drama"], "2025-08-01T20:00:00Z", episode_name="Ep 1"),
        _history_item("tv", "Sitcom Show", 2003, ["Comedy"], "2025-08-02T20:00:00Z", episode_name="Ep 1"),
        _history_item("tv", "New Show", 2002, ["Drama"], "2026-01-09T20:00:00Z", episode_name="Ep 1"),
    ]
    return {
        "schema": "vanguarr.judge.export.v1",
        "exported_at": "2026-01-10T00:00:00Z",
        "users": [
            {
                "username": "sam",
                "jellyfin_user_id": "user-sam",
                "history": sam_history,
                "hearts": [_heart_item("tv", "Old Show", 2001, ["Drama"])],
            },
            {
                "username": "alex",
                "jellyfin_user_id": "user-alex",
                "history": alex_history,
                "hearts": [_heart_item("movie", "Old Drama One", 1001, ["Drama"])],
            },
        ],
        "library": library,
    }


def test_evaluate_export_reports_per_user_metrics_movies_and_shows_apart() -> None:
    report = evaluate_export(
        _synthetic_household(),
        variant_names=["baseline"],
        cutoff_days=(14, 30, 90),
    )

    assert report["schema"] == "vanguarr.judge.export.v1"
    assert report["top_n"] == 20
    assert list(report["variants"]) == ["baseline"]
    users = report["variants"]["baseline"]["users"]
    assert list(users) == ["alex", "sam"]

    alex = users["alex"]
    assert alex["14d"]["hidden_total"] == 2
    assert alex["14d"]["hidden_movie"] == 1
    assert alex["14d"]["hidden_tv"] == 1
    assert alex["30d"]["hidden_total"] == 3
    assert alex["90d"]["hidden_total"] == 4
    sam = users["sam"]
    assert sam["14d"]["hidden_total"] == 1
    assert sam["14d"]["hidden_tv"] == 1
    assert sam["14d"]["hidden_movie"] == 0

    for user in users.values():
        for cutoff_result in user.values():
            for group in ("overall", "movie", "tv"):
                metrics = cutoff_result[group]
                assert {
                    "hidden_count",
                    "top_count",
                    "hits_at_20",
                    "recall@20",
                    "ndcg@20",
                    "mrr",
                    "first_hit_rank",
                    "distinct_genres",
                    "top_genre_share",
                    "score_spread",
                } <= set(metrics)
                assert metrics["top_count"] <= 20
                assert metrics["score_spread"] >= 0.0
    summary = report["variants"]["baseline"]["summary"]
    assert summary["hidden_total"] == 12
    assert summary["hidden_movie"] > 0
    assert summary["hidden_tv"] > 0
    assert report["sample_sizes"]["hidden_total"] == summary["hidden_total"]
    assert any("hidden" in warning for warning in report["warnings"])


def test_evaluate_export_is_deterministic_for_same_input() -> None:
    export = _synthetic_household()
    first = evaluate_export(export, variant_names=["baseline"])
    second = evaluate_export(export, variant_names=["baseline"])
    assert json.dumps(first, sort_keys=True) == json.dumps(second, sort_keys=True)


def test_evaluate_export_does_not_call_any_llm(monkeypatch) -> None:
    def fail(*args, **kwargs):
        raise AssertionError("The offline judge must not call an LLM.")

    monkeypatch.setattr(llm_module.LLMClient, "generate_json", fail)
    monkeypatch.setattr(llm_module.LLMClient, "generate_messages", fail)
    monkeypatch.setattr(llm_module, "acompletion", fail)

    report = evaluate_export(_synthetic_household(), variant_names=["baseline"])
    assert report["variants"]["baseline"]["summary"]["hidden_total"] > 0


def test_evaluate_export_rejects_unknown_variant() -> None:
    with pytest.raises(ValueError, match="Unknown scoring variant"):
        evaluate_export(_synthetic_household(), variant_names=["not-a-variant"])


def test_evaluate_export_compares_named_step_variant_with_baseline() -> None:
    report = evaluate_export(
        _synthetic_household(),
        variant_names=[
            "baseline",
            "step1_genre_vocab",
            "step2_history_decay",
            "step3_separate_tastes",
            "step4_distinctiveness",
        ],
    )

    assert list(report["variants"]) == [
        "baseline",
        "step1_genre_vocab",
        "step2_history_decay",
        "step3_separate_tastes",
        "step4_distinctiveness",
    ]
    assert report["variants"]["step1_genre_vocab"]["summary"]["hidden_total"] == report[
        "variants"
    ]["baseline"]["summary"]["hidden_total"]
    assert report["variants"]["step2_history_decay"]["summary"]["hidden_total"] == report[
        "variants"
    ]["baseline"]["summary"]["hidden_total"]
    assert report["variants"]["step3_separate_tastes"]["summary"]["hidden_total"] == report[
        "variants"
    ]["baseline"]["summary"]["hidden_total"]
    assert report["variants"]["step4_distinctiveness"]["summary"]["hidden_total"] == report[
        "variants"
    ]["baseline"]["summary"]["hidden_total"]
    assert report["variants"]["step1_genre_vocab"]["users"]["alex"]["14d"]["overall"][
        "recall@20"
    ] is not None


def test_list_metrics_recall_ndcg_mrr_variety_and_score_spread() -> None:
    ranked = [
        ({"media_type": "movie", "title": "Hidden Hit", "genres": ["Drama"], "media_id": 1}, 0.90),
        ({"media_type": "movie", "title": "Miss One", "genres": ["Drama"], "media_id": 2}, 0.85),
        ({"media_type": "movie", "title": "Hidden Second", "genres": ["Comedy"], "media_id": 3}, 0.70),
    ]
    hidden = {("movie", "hidden hit"), ("movie", "hidden second")}

    metrics = _list_metrics(ranked, hidden)

    assert metrics["hidden_count"] == 2
    assert metrics["hits_at_20"] == 2
    assert metrics["recall@20"] == 1.0
    expected_ndcg = (1.0 + 0.5) / (1.0 + (1.0 / math.log2(3)))
    assert metrics["ndcg@20"] == round(expected_ndcg, 6)
    assert metrics["mrr"] == 1.0
    assert metrics["first_hit_rank"] == 1
    assert metrics["distinct_genres"] == 2
    assert metrics["top_genre_share"] == 0.666667
    assert metrics["score_spread"] == 0.2


def test_evaluate_export_file_and_cli_use_the_same_numbers(tmp_path, capsys) -> None:
    export_path = tmp_path / "household.json"
    export_path.write_text(json.dumps(_synthetic_household()), encoding="utf-8")

    direct = evaluate_export_file(export_path, variant_names=["baseline"])
    exit_code = judge_module.main(["evaluate", "--export", str(export_path), "--variants", "baseline"])
    captured = capsys.readouterr()

    assert exit_code == 0
    assert json.loads(captured.out) == json.loads(json.dumps(direct))


def test_export_command_reads_only_and_writes_owner_only_file(tmp_path, monkeypatch) -> None:
    called: list[str] = []
    constructed_settings = {}

    class FakeJellyfinClient:
        def __init__(self, settings) -> None:
            constructed_settings["settings"] = settings

        async def list_users(self):
            called.append("list_users")
            return [
                {"Id": "u2", "Name": "zoe"},
                {"Id": "u1", "Name": "amy"},
            ]

        async def get_playback_history(self, user_id):
            called.append(f"history:{user_id}")
            return [_history_item("movie", "Old Drama One", 1001, ["Drama"], "2026-01-01T20:00:00Z")]

        async def get_favorite_items(self, user_id):
            called.append(f"hearts:{user_id}")
            return []

        async def get_library_items(self):
            called.append("library")
            return [_library_item("movie", "Old Drama One", 1001, ["Drama"])]

    monkeypatch.setattr(judge_module, "JellyfinClient", FakeJellyfinClient)
    output = tmp_path / "local-export.json"

    exit_code = judge_module.main(["export", "--output", str(output), "--base-url", "http://jellyfin.test"])

    assert exit_code == 0
    assert output.exists()
    assert output.stat().st_mode & 0o777 == 0o600
    assert called == ["list_users", "history:u1", "hearts:u1", "history:u2", "hearts:u2", "library"]
    assert constructed_settings["settings"].profile_use_full_history is True
    payload = json.loads(output.read_text(encoding="utf-8"))
    assert [user["username"] for user in payload["users"]] == ["amy", "zoe"]
    assert payload["library"][0]["Name"] == "Old Drama One"
    assert "api_key" not in json.dumps(payload).lower()

    second_exit = judge_module.main(["export", "--output", str(output), "--base-url", "http://jellyfin.test"])
    assert second_exit == 1
    force_exit = judge_module.main(
        ["export", "--output", str(output), "--base-url", "http://jellyfin.test", "--force"]
    )
    assert force_exit == 0
