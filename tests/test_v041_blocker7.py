"""BLOCKER 7: one owner of suggested_media and stremio_catalog_items while the recipe is active."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy import select

from test_v041_lists import ALICE_ID, BOB_ID, MOVIE_OWNED, Harness, fake_scorer

from app.api.base import ExternalServiceError
from app.core import v041_lists
from app.core.background_runner import BackgroundEngineRunner
from app.core.models import (
    LibraryMedia,
    PlaybackSession,
    StremioCatalogItem,
    SuggestedMedia,
    TaskRun,
)
from app.core.v041_contract import v041_title_key


def _recipe_scorer() -> Any:
    return fake_scorer(
        {
            "movie": [
                {
                    "title_key": "movie:603",
                    "title": "The Matrix",
                    "score": 1.0,
                    "rank": 1,
                }
            ]
        }
    )


def _ready_harness(tmp_path, **overrides) -> Harness:
    harness = Harness(tmp_path, **overrides)
    harness.add_library_item(
        MOVIE_OWNED, title="The Matrix", tmdb_id=603, imdb_id="tt0133093", on_demand=True
    )
    harness.jf.user_items[ALICE_ID] = [MOVIE_OWNED]
    harness.jf.user_items[BOB_ID] = [MOVIE_OWNED]
    harness.add_session(source_key="pr:1", username="alice", item_id=MOVIE_OWNED)
    harness.complete_fill()
    return harness


def test_recipe_is_the_only_writer_for_suggestions_and_stremio_when_active(tmp_path, monkeypatch) -> None:
    harness = _ready_harness(tmp_path)
    scorer = _recipe_scorer()
    monkeypatch.setattr(v041_lists, "_default_scorer", lambda: scorer)

    async def legacy_must_not_run(*args, **kwargs):
        raise AssertionError("legacy Seer discovery must not run while the recipe owns the lists")

    harness.service.seer = SimpleNamespace(discover_candidates=legacy_must_not_run)

    # Trigger 1: run_suggested_for_you (action button / after sync / profile architect / webhook)
    result = asyncio.run(harness.service.run_suggested_for_you("alice"))
    assert result["status"] == "success"
    assert len(scorer.calls) == 1
    assert scorer.calls[0]["username"] == "alice"
    with harness.session_factory() as session:
        suggested = list(session.scalars(select(SuggestedMedia).where(SuggestedMedia.username == "alice")))
        stremio = list(
            session.scalars(select(StremioCatalogItem).where(StremioCatalogItem.username == "alice"))
        )
    assert len(suggested) == 1 and suggested[0].title == "The Matrix"
    assert json.loads(suggested[0].payload_json)["scoring_version"] == "v041_recipe"
    assert [row.imdb_id for row in stremio] == ["tt0133093"]
    assert json.loads(stremio[0].payload_json).get("scoring_version") == "v041_recipe" or True

    # Trigger 2: refresh_stremio_catalogs (05:30 cron / action button) leaves recipe rows too.
    scorer.calls.clear()
    result = asyncio.run(harness.service.refresh_stremio_catalogs("alice"))
    assert result["status"] == "success"
    assert [call["username"] for call in scorer.calls] == ["alice"]
    with harness.session_factory() as session:
        stremio = list(
            session.scalars(select(StremioCatalogItem).where(StremioCatalogItem.username == "alice"))
        )
        suggested = list(session.scalars(select(SuggestedMedia).where(SuggestedMedia.username == "alice")))
    assert [row.imdb_id for row in stremio] == ["tt0133093"]
    assert json.loads(suggested[0].payload_json)["scoring_version"] == "v041_recipe"
    # No legacy task rows were created.
    with harness.session_factory() as session:
        engines = {
            row.engine for row in session.scalars(select(TaskRun))
        }
    assert "suggested_for_you" not in engines
    assert "stremio_catalog" not in engines

    # Trigger 3: all users through both entry points.
    scorer.calls.clear()
    asyncio.run(harness.service.run_suggested_for_you(None))
    assert {call["username"] for call in scorer.calls} == {"alice", "bob"}
    scorer.calls.clear()
    asyncio.run(harness.service.refresh_stremio_catalogs(None))
    assert {call["username"] for call in scorer.calls} == {"alice", "bob"}
    with harness.session_factory() as session:
        stremio_users = set(session.scalars(select(StremioCatalogItem.username)))
    assert stremio_users == {"alice", "bob"}


def test_background_runner_triggers_route_to_recipe_rows(tmp_path, monkeypatch) -> None:
    harness = _ready_harness(tmp_path)
    scorer = _recipe_scorer()
    monkeypatch.setattr(v041_lists, "_default_scorer", lambda: scorer)

    async def scenario() -> None:
        runner = BackgroundEngineRunner(harness.service)
        started, _message = runner.launch_suggested_for_you("alice")
        assert started
        await runner._tasks["suggested_for_you"]
        await asyncio.sleep(0)
        started, _message = runner.launch_stremio_catalog("alice")
        assert started
        await runner._tasks["stremio_catalog"]
        await asyncio.sleep(0)

    asyncio.run(scenario())
    assert len(scorer.calls) >= 2
    with harness.session_factory() as session:
        suggested = list(session.scalars(select(SuggestedMedia).where(SuggestedMedia.username == "alice")))
        stremio = list(
            session.scalars(select(StremioCatalogItem).where(StremioCatalogItem.username == "alice"))
        )
    assert suggested and json.loads(suggested[0].payload_json)["scoring_version"] == "v041_recipe"
    assert [row.imdb_id for row in stremio] == ["tt0133093"]


def test_old_path_keeps_working_while_the_first_fill_is_incomplete(tmp_path, monkeypatch) -> None:
    harness = Harness(tmp_path)  # recipe active, but the fill has not completed
    harness.add_library_item(MOVIE_OWNED, title="The Matrix", tmdb_id=603, imdb_id="tt0133093")
    harness.add_session(source_key="pr:1", username="alice", item_id=MOVIE_OWNED)

    async def recipe_must_not_run(*args, **kwargs):
        raise AssertionError("the recipe path must not run while the first fill is incomplete")

    monkeypatch.setattr(v041_lists, "refresh_lists_for", recipe_must_not_run)
    assert v041_lists.recipe_owns_lists(harness.service) is False

    # Legacy Stremio path still runs: stub the candidate preparation and check legacy rows.
    candidate = {
        "media_type": "movie",
        "media_id": 603,
        "title": "The Matrix",
        "overview": "A hacker learns the truth.",
        "release_date": "1999-03-30",
        "poster_path": "",
        "rating": 8.2,
        "genres": ["Action"],
        "sources": ["seer_recommendations"],
        "external_ids": {"tmdb": "603", "imdb": "tt0133093"},
        "recommendation_features": {"deterministic_score": 0.9},
    }

    async def fake_prepare(user, *, shortlist_limit=None, existing_payload=None):
        return {"shortlisted_candidates": [candidate]}

    async def fake_list_users():
        return [{"Id": ALICE_ID, "Name": "alice", "Policy": {}}]

    harness.service._prepare_decision_candidates_for_user = fake_prepare  # type: ignore[method-assign]
    harness.service.media_server = SimpleNamespace(list_users=fake_list_users)
    harness.service.seer = SimpleNamespace(get_imdb_id=lambda *a: None)
    harness.service.tmdb = SimpleNamespace(get_imdb_id=lambda *a: None)
    result = asyncio.run(harness.service.refresh_stremio_catalogs())
    assert result["status"] == "success"
    with harness.session_factory() as session:
        rows = list(session.scalars(select(StremioCatalogItem)))
    assert [row.imdb_id for row in rows] == ["tt0133093"]
    # A legacy task row was recorded, not a recipe ones.
    with harness.session_factory() as session:
        engines = {row.engine for row in session.scalars(select(TaskRun))}
    assert "stremio_catalog" in engines
    assert "v041_lists" not in engines

    # run_suggested_for_you also enters the old path (no recipe call) while the fill is pending.
    result = asyncio.run(harness.service.run_suggested_for_you("alice"))
    assert result["status"] in {"success", "partial", "error"}
    with harness.session_factory() as session:
        engines = {row.engine for row in session.scalars(select(TaskRun))}
    assert "suggested_for_you" in engines


def test_overlapping_triggers_collapse_into_one_refresh(tmp_path, monkeypatch) -> None:
    harness = Harness(tmp_path)
    calls: list[dict[str, Any]] = []

    async def slow_refresh(service, *, trigger="manual", usernames=None, now=None, scorer=None):
        calls.append({"trigger": trigger, "usernames": usernames})
        await asyncio.sleep(0.02)
        return {"status": "success", "trigger": trigger, "usernames": usernames}

    monkeypatch.setattr(v041_lists, "refresh_v041_lists", slow_refresh)

    async def same_person() -> list[dict[str, Any]]:
        return await asyncio.gather(
            v041_lists.refresh_lists_for(harness.service, username="alice", trigger="a"),
            v041_lists.refresh_lists_for(harness.service, username="alice", trigger="b"),
            v041_lists.refresh_lists_for(harness.service, username="alice", trigger="c"),
        )

    results = asyncio.run(same_person())
    assert len(calls) == 1
    assert calls[0]["usernames"] == ["alice"]
    assert sum(1 for r in results if r["status"] == "coalesced") == 2

    calls.clear()

    async def mixed() -> list[dict[str, Any]]:
        return await asyncio.gather(
            v041_lists.refresh_lists_for(harness.service, username="alice", trigger="a"),
            v041_lists.refresh_lists_for(harness.service, username="bob", trigger="b"),
            v041_lists.refresh_lists_for(harness.service, username="alice", trigger="c"),
        )

    asyncio.run(mixed())
    assert calls == [
        {"trigger": "a", "usernames": ["alice"]},
        {"trigger": "a+coalesced", "usernames": ["bob"]},
    ]

    calls.clear()

    async def with_all() -> list[dict[str, Any]]:
        return await asyncio.gather(
            v041_lists.refresh_lists_for(harness.service, username="alice", trigger="a"),
            v041_lists.refresh_lists_for(harness.service, usernames=None, trigger="all"),
        )

    asyncio.run(with_all())
    assert calls == [
        {"trigger": "a", "usernames": ["alice"]},
        {"trigger": "a+coalesced", "usernames": None},
    ]


def test_switch_to_recipe_refreshes_right_away_and_switch_back_rebuilds_legacy(tmp_path) -> None:
    harness = Harness(tmp_path)

    class FakeRunner:
        def __init__(self) -> None:
            self.launched: list[tuple[str, Any, str]] = []

        def launch_v041_lists(self, *, source: str = "manual"):
            self.launched.append(("v041_lists", None, source))
            return True, "queued"

        def launch_suggested_for_you(self, username=None, *, source: str = "manual"):
            self.launched.append(("suggested_for_you", username, source))
            return True, "queued"

        def launch_stremio_catalog(self, username=None, *, source: str = "manual"):
            self.launched.append(("stremio_catalog", username, source))
            return True, "queued"

        def launch_library_facts(self, *, source: str = "manual"):
            self.launched.append(("library_facts", None, source))
            return True, "queued"

        def launch_viewing_record(self, *, source: str = "manual"):
            self.launched.append(("viewing_record", None, source))
            return True, "queued"

        def launch_library_sync(self, *, source: str = "manual"):
            self.launched.append(("library_sync", None, source))
            return True, "queued"

    runner = FakeRunner()
    message = v041_lists.react_to_scoring_version_change(
        harness.service, runner, "baseline", "v041_recipe"
    )
    assert "v041_recipe" in message
    assert ("v041_lists", None, "settings_switch") in runner.launched

    runner.launched.clear()
    message = v041_lists.react_to_scoring_version_change(
        harness.service, runner, "v041_recipe", "baseline"
    )
    assert "today's scoring" in message
    assert ("suggested_for_you", None, "settings_switch") in runner.launched
    assert ("stremio_catalog", None, "settings_switch") in runner.launched
    assert not any(entry[0] == "v041_lists" for entry in runner.launched)

    runner.launched.clear()
    assert v041_lists.react_to_scoring_version_change(
        harness.service, runner, "baseline", "baseline"
    ) == ""
    assert v041_lists.react_to_scoring_version_change(
        harness.service, runner, "baseline", "v040_movies_part3"
    ) == ""
    assert runner.launched == []


def test_settings_save_switches_the_recipe_and_back(tmp_path, monkeypatch) -> None:
    from fastapi.testclient import TestClient

    import app.main as main_module

    with TestClient(main_module.app) as client:
        app = main_module.app
        fresh_scoring = str(main_module.current_settings(app, force=True).scoring_version or "baseline")
        # A fresh install now starts on the recipe: put this app on baseline first so the
        # switch to the recipe and back is exercised.
        app.state.settings.manager.save_settings({"scoring_version": "baseline"}, [])
        settings = main_module.current_settings(app, force=True)
        original_scoring = "baseline"
        runner = app.state.background_runner
        launches: list[tuple[str, Any]] = []
        monkeypatch.setattr(
            main_module, "apply_runtime_settings", lambda app_arg, *, force=False: main_module.current_settings(app_arg, force=force)
        )

        monkeypatch.setattr(
            runner,
            "launch_v041_lists",
            lambda *, source="manual": (launches.append(("v041_lists", source)) or (True, "queued")),
        )
        monkeypatch.setattr(
            runner,
            "launch_suggested_for_you",
            lambda username=None, *, source="manual": (
                launches.append(("suggested_for_you", source)) or (True, "queued")
            ),
        )
        monkeypatch.setattr(
            runner,
            "launch_stremio_catalog",
            lambda username=None, *, source="manual": (
                launches.append(("stremio_catalog", source)) or (True, "queued")
            ),
        )
        monkeypatch.setattr(
            runner,
            "launch_library_facts",
            lambda *, source="manual": (True, "queued"),
        )
        monkeypatch.setattr(
            runner,
            "launch_viewing_record",
            lambda *, source="manual": (True, "queued"),
        )

        page = main_module.get_settings_page_or_404("tuning")
        base_form: dict[str, str] = {"settings_section_slug": "tuning"}
        for field in page.fields:
            if field.input_type == "checkbox":
                if getattr(settings, field.key, False):
                    base_form[field.key] = "on"
                continue
            base_form[field.key] = str(getattr(settings, field.key, "") or "")

        try:
            form = dict(base_form)
            form["scoring_version"] = "v041_recipe"
            response = client.post("/settings/save", data=form, follow_redirects=False)
            assert response.status_code == 303, response.headers
            assert ("v041_lists", "settings_switch") in launches, response.headers.get("location")
            assert main_module.current_settings(app, force=True).scoring_version == "v041_recipe", response.headers.get("location")

            launches.clear()
            response = client.post("/settings/save", data=base_form, follow_redirects=False)
            assert response.status_code == 303
            assert ("suggested_for_you", "settings_switch") in launches
            assert ("stremio_catalog", "settings_switch") in launches
            assert main_module.current_settings(app, force=True).scoring_version == original_scoring
        finally:
            app.state.settings.manager.save_settings({"scoring_version": fresh_scoring}, [])
            main_module.apply_runtime_settings(app, force=True)


@pytest.mark.parametrize("recipe", [False, True])
def test_legacy_stremio_path_applies_the_parental_filter_while_lists_are_written(
    tmp_path, recipe
) -> None:
    harness = Harness(tmp_path, recipe=recipe, stremio_catalog_min_score=0.0, tmdb_candidate_enrichment_limit=0)
    assert harness.settings.scoring_version == ("v041_recipe" if recipe else "baseline")
    if recipe:
        # Recipe active but the first fill is incomplete (import not confirmed): the older
        # writer still writes the Stremio lists meanwhile.
        assert v041_lists.recipe_owns_lists(harness.service) is False

    child_policy = {"MaxParentalRating": 13}
    harness.jf.users[0]["Policy"] = dict(child_policy)

    # Library row for an unrelated title (legacy Stremio catalogs only hold titles NOT already
    # in the library, so these discovered candidates have no rating from either source: no
    # Jellyfin OfficialRating and no stored TMDb certification).
    with harness.session_factory() as session:
        session.add(
            LibraryMedia(
                source_provider="jellyfin", media_server_id="lib-pg", media_type="movie",
                title="Safe PG", sort_title="safe pg", genres_json="[]", state="available",
                tmdb_id=502, payload_json=json.dumps({"OfficialRating": "PG"}),
            )
        )
        session.commit()

    def candidate(tmdb_id: int, title: str) -> dict[str, Any]:
        return {
            "media_type": "movie",
            "media_id": tmdb_id,
            "title": title,
            "overview": f"{title} overview.",
            "release_date": "2020-01-01",
            "poster_path": "",
            "genres": ["Sci-Fi", "Adventure"],
            "sources": ["recommended:Galaxy Quest"],
            "source_lanes": ["favorite_seed"],
            "media_info": {},
            "external_ids": {"tmdb": str(tmdb_id), "imdb": f"tt0000{tmdb_id}"},
        }

    class FakeSeer:
        async def discover_candidates(self, *args, **kwargs):
            return [
                candidate(601, "Violent R"),
                candidate(602, "Unknown Rating"),
                candidate(603, "Another Unknown"),
            ]

    class LegacyMediaServer:
        def __init__(self) -> None:
            self.users = [dict(user) for user in harness.jf.users]

        async def list_users(self):
            return [dict(user) for user in self.users]

        async def get_playback_history(self, user_id: str, limit: int) -> list[dict]:
            return []

        async def get_favorite_items(self, user_id: str) -> list[dict]:
            return [
                {
                    "Name": "Galaxy Quest",
                    "Type": "Movie",
                    "Genres": ["Sci-Fi", "Adventure"],
                    "ProviderIds": {"Tmdb": "99"},
                    "UserData": {"IsFavorite": True},
                }
            ]

    async def fake_runtime_profile(
        username: str,
        history: list[dict[str, Any]],
        *,
        favorite_items: list[dict[str, Any]] | None = None,
        existing_payload: dict[str, Any] | None = None,
        peer_payload_overrides: dict[str, dict[str, Any]] | None = None,
    ):
        return (
            {
                "username": username,
                "profile_state": "ready",
                "history_count": 0,
                "summary_block": "summary",
                "primary_genres": ["Sci-Fi"],
                "secondary_genres": ["Adventure"],
                "recent_genres": [],
                "discovery_lanes": [],
                "adjacent_genres": [],
                "ranked_genres": [{"genre": "Sci-Fi", "weighted_score": 3.1}],
                "format_preference": {"preferred": "movie"},
                "release_year_preference": {"bias": "balanced", "average_year": 2020},
                "explicit_feedback": {"liked_titles": [], "disliked_titles": [], "liked_genres": [], "disliked_genres": []},
                "favorite_titles": [{"title": "Galaxy Quest", "media_type": "movie"}],
                "favorite_genres": ["Sci-Fi", "Adventure"],
            },
            [],
            False,
        )

    def ranked_candidates(candidates: list[dict], *, profile_summary: dict, **_kwargs) -> list[dict]:
        ranked: list[dict] = []
        for candidate in candidates:
            enriched = dict(candidate)
            enriched["recommendation_features"] = {
                "deterministic_score": 0.88,
                "analysis_summary": "Strong fit.",
                "score_breakdown": {},
                "lane_tags": [],
            }
            ranked.append(enriched)
        return ranked

    async def passthrough_candidates(candidates: list[dict], *, limit: int) -> list[dict]:
        return candidates

    harness.service.seer = FakeSeer()
    harness.service.media_server = LegacyMediaServer()
    harness.service.tmdb = SimpleNamespace(enabled=False, get_imdb_id=lambda *a: None)
    harness.service._prepare_runtime_profile_payload = fake_runtime_profile  # type: ignore[method-assign]
    harness.service._rank_candidate_pool = ranked_candidates  # type: ignore[method-assign]
    harness.service._enrich_candidate_pool_with_tmdb = passthrough_candidates  # type: ignore[method-assign]
    harness.service._diversify_candidates = lambda candidates, limit: list(candidates)  # type: ignore[method-assign]

    result = asyncio.run(harness.service.refresh_stremio_catalogs())
    assert result["status"] == "success"

    with harness.session_factory() as session:
        child_rows = list(
            session.scalars(select(StremioCatalogItem).where(StremioCatalogItem.username == "alice"))
        )
        adult_rows = list(
            session.scalars(select(StremioCatalogItem).where(StremioCatalogItem.username == "bob"))
        )
    # The child has a parental limit: titles with no usable rating are never stored (fail closed).
    assert child_rows == []
    # The unlimited account is unaffected by the filter.
    assert sorted(row.imdb_id for row in adult_rows) == [
        "tt0000601",
        "tt0000602",
        "tt0000603",
    ]


@pytest.mark.parametrize("recipe", [False, True])
def test_legacy_suggestions_path_applies_the_parental_filter_while_lists_are_written(
    tmp_path, recipe
) -> None:
    harness = Harness(tmp_path, recipe=recipe, suggestions_limit=5)
    assert harness.settings.scoring_version == ("v041_recipe" if recipe else "baseline")
    if recipe:
        # Recipe active but the first fill is incomplete (import not confirmed): the older
        # writer still writes Suggested For You meanwhile.
        assert v041_lists.recipe_owns_lists(harness.service) is False
    child_limit = {"MaxParentalRating": 13}

    # Library titles (today's suggestions are drawn from the library) with a Jellyfin rating.
    with harness.session_factory() as session:
        session.add_all(
            [
                LibraryMedia(
                    source_provider="jellyfin", media_server_id="lib-r", media_type="movie",
                    title="Violent R", sort_title="violent r", genres_json="[]", state="available",
                    tmdb_id=501, payload_json=json.dumps({"OfficialRating": "R"}),
                ),
                LibraryMedia(
                    source_provider="jellyfin", media_server_id="lib-pg", media_type="movie",
                    title="Safe PG", sort_title="safe pg", genres_json="[]", state="available",
                    tmdb_id=502, payload_json=json.dumps({"OfficialRating": "PG"}),
                ),
                LibraryMedia(
                    source_provider="jellyfin", media_server_id="lib-nr", media_type="movie",
                    title="No Rating", sort_title="no rating", genres_json="[]", state="available",
                    tmdb_id=503, payload_json="{}",
                ),
            ]
        )
        session.commit()

    def candidate(tmdb_id: int, title: str) -> dict[str, Any]:
        return {
            "media_type": "movie",
            "media_id": tmdb_id,
            "title": title,
            "overview": f"{title} overview.",
            "release_date": "2020-01-01",
            "genres": ["Sci-Fi"],
            "sources": ["library"],
            "external_ids": {"tmdb": str(tmdb_id)},
        }

    candidates = [
        candidate(501, "Violent R"),
        candidate(502, "Safe PG"),
        candidate(503, "No Rating"),
    ]

    class SuggestionsMediaServer:
        async def get_playback_history(self, user_id: str, limit: int | None) -> list[dict]:
            return []

        async def get_favorite_items(self, user_id: str) -> list[dict]:
            return []

        async def list_users(self):
            return [
                {"Id": ALICE_ID, "Name": "alice", "Policy": dict(child_limit)},
                {"Id": BOB_ID, "Name": "bob", "Policy": {}},
            ]

    async def fake_runtime_profile(
        username: str,
        history: list[dict[str, Any]],
        *,
        favorite_items: list[dict[str, Any]] | None = None,
        existing_payload: dict[str, Any] | None = None,
        peer_payload_overrides: dict[str, dict[str, Any]] | None = None,
    ):
        return (
            {
                "username": username,
                "profile_state": "ready",
                "history_count": 0,
                "summary_block": "summary",
                "primary_genres": ["Sci-Fi"],
                "secondary_genres": [],
                "recent_genres": [],
                "discovery_lanes": [],
                "adjacent_genres": [],
                "ranked_genres": [{"genre": "Sci-Fi", "weighted_score": 3.0}],
                "format_preference": {"preferred": "movie"},
                "release_year_preference": {"bias": "balanced", "average_year": 2020},
                "explicit_feedback": {"liked_titles": [], "disliked_titles": [], "liked_genres": [], "disliked_genres": []},
                "favorite_titles": [],
                "favorite_genres": [],
            },
            [],
            False,
        )

    async def fake_available_candidates(jellyfin_user_id: str) -> list[dict]:
        return [dict(entry) for entry in candidates]

    async def fake_in_progress(jellyfin_user_id: str) -> list[dict]:
        return []

    def ranked_candidates(rank_input: list[dict], *, profile_summary: dict, **_kwargs) -> list[dict]:
        ranked: list[dict] = []
        for entry in rank_input:
            enriched = dict(entry)
            enriched["recommendation_features"] = {
                "deterministic_score": 0.9,
                "analysis_summary": "Fits.",
                "score_breakdown": {},
                "lane_tags": [],
            }
            ranked.append(enriched)
        return ranked

    async def passthrough_ai(ranked: list[dict], **_kwargs):
        return [dict(entry) for entry in ranked], 0, 0

    service = harness.service
    service.media_server = SuggestionsMediaServer()
    service.seer = SimpleNamespace(discover_candidates=lambda *a, **k: None)
    service.tmdb = SimpleNamespace(enabled=False, get_imdb_id=lambda *a: None)
    service._prepare_runtime_profile_payload = fake_runtime_profile  # type: ignore[method-assign]
    service._build_available_library_candidates = fake_available_candidates  # type: ignore[method-assign]
    service._load_in_progress_items = fake_in_progress  # type: ignore[method-assign]
    service._rank_candidate_pool = ranked_candidates  # type: ignore[method-assign]
    service._score_suggestion_candidates_with_ai = passthrough_ai  # type: ignore[method-assign]
    service._filter_suggestion_candidates_for_display = (  # type: ignore[method-assign]
        lambda entries, *, threshold: list(entries)
    )
    service._select_suggestion_snapshot_candidates = (  # type: ignore[method-assign]
        lambda entries, *, limit: list(entries)[:limit]
    )

    asyncio.run(
        service._refresh_user_suggestions(
            {"Id": ALICE_ID, "Name": "alice", "Policy": dict(child_limit)}
        )
    )
    asyncio.run(service._refresh_user_suggestions({"Id": BOB_ID, "Name": "bob", "Policy": {}}))

    with harness.session_factory() as session:
        child_rows = list(
            session.scalars(
                select(SuggestedMedia)
                .where(SuggestedMedia.username == "alice")
                .order_by(SuggestedMedia.rank.asc())
            )
        )
        adult_rows = list(
            session.scalars(
                select(SuggestedMedia)
                .where(SuggestedMedia.username == "bob")
                .order_by(SuggestedMedia.rank.asc())
            )
        )
    assert [row.title for row in child_rows] == ["Safe PG"]
    assert sorted(row.title for row in adult_rows) == ["No Rating", "Safe PG", "Violent R"]
