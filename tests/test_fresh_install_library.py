"""V-042 fresh-install blocker: an empty library must start Library Sync and hold the fill."""

from __future__ import annotations

import asyncio
import logging
from urllib.parse import parse_qs, unquote_plus, urlparse
from test_v041_lists import ALICE_ID, MOVIE_OWNED, Harness, fake_scorer

from app.core import background_runner, v041_lists, viewing_record


class _Runner:
    def __init__(self) -> None:
        self.launched: list[tuple[str, str]] = []

    def launch_library_sync(self, *, source: str = "manual"):
        self.launched.append(("library_sync", source))
        return True, "queued"

    def launch_viewing_record(self, *, source: str = "manual"):
        self.launched.append(("viewing_record", source))
        return True, "queued"


def test_startup_kickoff_starts_library_sync_only_when_empty_and_ready(tmp_path) -> None:
    harness = Harness(tmp_path)
    assert harness.settings.library_sync_enabled is True
    assert v041_lists.library_sync_needed(harness.service) is True

    runner = _Runner()
    assert v041_lists.kickoff_library_sync_if_empty(harness.service, runner, source="startup") == [
        "library_sync"
    ]
    assert runner.launched == [("library_sync", "startup")]

    # An existing install with a filled library does no extra sync at startup.
    harness.add_library_item(MOVIE_OWNED, title="The Matrix", tmdb_id=603, imdb_id="tt0133093")
    runner = _Runner()
    assert v041_lists.kickoff_library_sync_if_empty(harness.service, runner) == []
    assert runner.launched == []

    # Library Sync disabled: nothing starts.
    disabled = Harness(tmp_path / "disabled", library_sync_enabled=False)
    runner = _Runner()
    assert v041_lists.kickoff_library_sync_if_empty(disabled.service, runner) == []
    assert runner.launched == []

    # Media server not configured yet: nothing starts.
    unconfigured = Harness(
        tmp_path / "unconfigured", jellyfin_base_url=None, jellyfin_api_key=None
    )
    runner = _Runner()
    assert v041_lists.kickoff_library_sync_if_empty(unconfigured.service, runner) == []
    assert runner.launched == []


def test_fill_is_not_complete_while_the_library_is_empty_and_explains_why(tmp_path) -> None:
    scorer = fake_scorer({"movie": []})

    harness = Harness(tmp_path)
    harness.set_import_state("complete")
    fill = v041_lists.fill_status(harness.service)
    assert fill["library_empty"] is True
    assert fill["library_titles"] == 0
    assert fill["library_sync_enabled"] is True
    assert fill["media_server_ready"] is True
    assert fill["complete"] is False
    waiting = asyncio.run(v041_lists.refresh_v041_lists(harness.service, scorer=scorer))
    assert waiting["status"] == "waiting"
    assert "the library has no titles yet (Library Sync has not finished)" in waiting["summary"]
    assert scorer.calls == []

    # Library Sync disabled: the status says why the lists are empty.
    disabled = Harness(tmp_path / "disabled", library_sync_enabled=False)
    disabled.set_import_state("complete")
    fill = v041_lists.fill_status(disabled.service)
    assert fill["library_empty"] is True
    assert fill["library_sync_enabled"] is False
    assert fill["complete"] is False
    waiting = asyncio.run(v041_lists.refresh_v041_lists(disabled.service, scorer=scorer))
    assert waiting["status"] == "waiting"
    assert "Library Sync is turned off" in waiting["summary"]

    # Media server not configured yet: also explained.
    unconfigured = Harness(
        tmp_path / "unconfigured", jellyfin_base_url=None, jellyfin_api_key=None
    )
    unconfigured.set_import_state("complete")
    fill = v041_lists.fill_status(unconfigured.service)
    assert fill["media_server_ready"] is False
    assert fill["complete"] is False
    waiting = asyncio.run(v041_lists.refresh_v041_lists(unconfigured.service, scorer=scorer))
    assert waiting["status"] == "waiting"
    assert "the media server is not configured yet" in waiting["summary"]


def test_history_finishing_before_the_sync_waits_then_builds_lists(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.set_import_state("complete")  # history import finished, library not synced yet
    scorer = fake_scorer(
        {"movie": [{"title_key": "movie:603", "title": "The Matrix", "score": 1.0, "rank": 1}]}
    )

    waiting = asyncio.run(v041_lists.refresh_v041_lists(harness.service, scorer=scorer))
    assert waiting["status"] == "waiting"
    assert "the library has no titles yet" in waiting["summary"]
    assert scorer.calls == []

    # Library Sync finishes: titles indexed, no TMDb needed, lists build.
    harness.add_library_item(MOVIE_OWNED, title="The Matrix", tmdb_id=603, imdb_id="tt0133093")
    harness.jf.user_items[ALICE_ID] = [MOVIE_OWNED]
    assert v041_lists.fill_status(harness.service)["complete"] is True
    done = asyncio.run(v041_lists.refresh_v041_lists(harness.service, scorer=scorer))
    assert done["status"] == "success"
    assert scorer.calls


def test_sync_finishing_before_history_waits_for_history_then_builds_lists(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_library_item(MOVIE_OWNED, title="The Matrix", tmdb_id=603, imdb_id="tt0133093")
    harness.jf.user_items[ALICE_ID] = [MOVIE_OWNED]
    scorer = fake_scorer(
        {"movie": [{"title_key": "movie:603", "title": "The Matrix", "score": 1.0, "rank": 1}]}
    )
    # Library indexed first; the Playback Reporting import has not confirmed completion yet.
    fill = v041_lists.fill_status(harness.service)
    assert fill["library_empty"] is False
    assert fill["import_pending"] is True
    assert fill["complete"] is False
    waiting = asyncio.run(v041_lists.refresh_v041_lists(harness.service, scorer=scorer))
    assert waiting["status"] == "waiting"
    assert "the Playback Reporting import is still catching up" in waiting["summary"]
    assert scorer.calls == []

    harness.set_import_state("complete")
    assert v041_lists.fill_status(harness.service)["complete"] is True
    done = asyncio.run(v041_lists.refresh_v041_lists(harness.service, scorer=scorer))
    assert done["status"] == "success"
    assert scorer.calls


def test_failed_first_sync_retries_with_backoff_and_empty_success_does_not(tmp_path) -> None:
    async def scenario() -> None:
        harness = Harness(tmp_path)
        runner = background_runner.BackgroundEngineRunner(harness.service)
        launches: list[str] = []
        runner.launch_library_sync = (  # type: ignore[method-assign]
            lambda *, source="manual": (launches.append(source) or (True, "queued"))
        )

        # A failed first sync schedules one retry after the short delay; it does not loop fast.
        runner._retry_first_library_sync_if_needed({"status": "error"})
        assert runner._library_sync_retry_handle is not None
        assert launches == []
        assert runner._library_sync_retry_delay == background_runner.LIBRARY_SYNC_RETRY_SECONDS
        runner._library_sync_retry_handle.cancel()
        runner._library_sync_retry_handle = None

        # Firing the retry launches the sync when the library is still empty.
        runner._launch_first_library_sync_retry()
        assert launches == ["first_sync_retry"]

        # A second failure backs off further (double, capped), not faster.
        runner._retry_first_library_sync_if_needed({"status": "partial"})
        assert runner._library_sync_retry_delay == background_runner.LIBRARY_SYNC_RETRY_SECONDS * 2
        runner._library_sync_retry_handle.cancel()
        runner._library_sync_retry_handle = None

        # A successful sync that indexes 0 titles (a library that really is empty) never retries.
        runner._retry_first_library_sync_if_needed({"status": "success"})
        assert runner._library_sync_retry_handle is None
        assert runner._library_sync_retry_delay == 0.0

        # A failed sync after the library has titles does not retry either.
        harness.add_library_item(MOVIE_OWNED, title="The Matrix", tmdb_id=603)
        runner._retry_first_library_sync_if_needed({"status": "error"})
        assert runner._library_sync_retry_handle is None

        # Shutdown cancels a pending retry timer.
        empty = Harness(tmp_path / "shutdown")
        runner2 = background_runner.BackgroundEngineRunner(empty.service)
        runner2._retry_first_library_sync_if_needed({"status": "error"})
        assert runner2._library_sync_retry_handle is not None
        await runner2.shutdown()
        assert runner2._library_sync_retry_handle is None

    asyncio.run(scenario())


def test_settings_page_explains_an_empty_library_with_sync_disabled(tmp_path, monkeypatch) -> None:
    from fastapi.testclient import TestClient

    import app.main as main_module

    with TestClient(main_module.app) as client:
        service = main_module.app.state.vanguarr
        monkeypatch.setattr(
            service,
            "get_v041_fill_status",
            lambda: {
                "facts_pending": 0,
                "details_pending": 0,
                "import_pending": False,
                "library_empty": True,
                "library_titles": 0,
                "library_sync_enabled": False,
                "media_server_ready": True,
                "completed_at": None,
                "complete": False,
            },
        )
        page = client.get("/settings/scheduling")
        assert page.status_code == 200
        assert "The library has no titles yet because Library Sync is turned off" in page.text


def test_settings_save_kicks_library_sync_when_the_media_server_is_saved(tmp_path, monkeypatch) -> None:
    from fastapi.testclient import TestClient

    import app.main as main_module

    with TestClient(main_module.app) as client:
        app = main_module.app
        calls: list[str] = []
        monkeypatch.setattr(
            main_module,
            "apply_runtime_settings",
            lambda app_arg, *, force=False: main_module.current_settings(app_arg, force=force),
        )
        monkeypatch.setattr(
            v041_lists,
            "kickoff_library_sync_if_empty",
            lambda service, runner, *, source="startup": (calls.append(source) or []),
        )
        settings = main_module.current_settings(app, force=True)
        page = main_module.get_settings_page_or_404("tuning")
        form: dict[str, str] = {"settings_section_slug": "tuning"}
        for field in page.fields:
            if field.input_type == "checkbox":
                if getattr(settings, field.key, False):
                    form[field.key] = "on"
                continue
            form[field.key] = str(getattr(settings, field.key, "") or "")
        response = client.post("/settings/save", data=form, follow_redirects=False)
        assert response.status_code == 303
        assert "settings_save" in calls


def test_settings_save_toast_names_the_library_sync_with_the_kickoff_path_live(
    tmp_path, monkeypatch, caplog
) -> None:
    """Real route: POST /settings/save with the real kickoff path, asserting the toast text.

    A broad except around the kickoff swallowed an UnboundLocalError before; this asserts the
    observable redirect message, not only that the kickoff call happened.
    """
    from fastapi.testclient import TestClient

    import app.main as main_module

    with TestClient(main_module.app) as client:
        app = main_module.app
        runner = app.state.background_runner
        launches: list[str] = []
        monkeypatch.setattr(
            main_module,
            "apply_runtime_settings",
            lambda app_arg, *, force=False: main_module.current_settings(app_arg, force=force),
        )
        # Keep the kickoff decision itself live (library_sync_needed / kickoff function), only
        # controlling the underlying state and the runner side effect.
        monkeypatch.setattr(v041_lists, "_library_title_count", lambda service: 0)
        monkeypatch.setattr(v041_lists, "_jellyfin_ready", lambda settings: True)
        monkeypatch.setattr(
            runner,
            "launch_library_sync",
            lambda *, source="manual": (launches.append(source) or (True, "queued")),
        )
        app.state.settings.manager.save_settings(
            {"library_sync_enabled": True}, []
        )
        settings = main_module.current_settings(app, force=True)
        page = main_module.get_settings_page_or_404("tuning")
        form: dict[str, str] = {"settings_section_slug": "tuning"}
        for field in page.fields:
            if field.input_type == "checkbox":
                if getattr(settings, field.key, False):
                    form[field.key] = "on"
                continue
            form[field.key] = str(getattr(settings, field.key, "") or "")

        with caplog.at_level(logging.ERROR, logger="vanguarr"):
            response = client.post("/settings/save", data=form, follow_redirects=False)
        assert response.status_code == 303
        assert launches == ["settings_save"]
        query = parse_qs(urlparse(response.headers["location"]).query)
        toast = unquote_plus(query["toast"][0])
        assert toast.endswith("Library Sync started for the empty library.")
        assert toast.startswith(f"Saved {page.title.lower()} settings.")
        assert "Library Sync kickoff after settings save failed" not in caplog.text
        assert "UnboundLocalError" not in caplog.text


def test_kickoff_viewing_record_starts_only_when_import_is_pending(tmp_path) -> None:
    harness = Harness(tmp_path)
    assert viewing_record.import_pending(harness.service) is True
    runner = _Runner()
    assert v041_lists.kickoff_viewing_record_if_import_pending(
        harness.service, runner, source="settings_save"
    ) == ["viewing_record"]
    assert runner.launched == [("viewing_record", "settings_save")]

    # Import already complete: nothing starts.
    harness.set_import_state("complete")
    runner = _Runner()
    assert v041_lists.kickoff_viewing_record_if_import_pending(harness.service, runner) == []
    assert runner.launched == []

    # Viewing Record off: nothing starts.
    harness.set_import_state("pending")
    off = Harness(tmp_path / "off", viewing_record_enabled=False)
    runner = _Runner()
    assert v041_lists.kickoff_viewing_record_if_import_pending(off.service, runner) == []

    # Media server not configured yet: nothing starts.
    unconfigured = Harness(
        tmp_path / "unconfigured", jellyfin_base_url=None, jellyfin_api_key=None
    )
    runner = _Runner()
    assert v041_lists.kickoff_viewing_record_if_import_pending(unconfigured.service, runner) == []


def test_first_library_sync_retry_success_starts_pending_viewing_record(tmp_path) -> None:
    async def scenario() -> None:
        harness = Harness(tmp_path)
        runner = background_runner.BackgroundEngineRunner(harness.service)
        launches: list[str] = []
        runner.launch_viewing_record = (  # type: ignore[method-assign]
            lambda *, source="manual": (launches.append(source) or (True, "queued"))
        )

        class _Done:
            def result(self):
                return {"status": "success", "indexed": 0, "added": 0}

        # A successful first sync that was a retry starts the pending play-history import.
        runner._library_sync_was_retry = True
        runner._handle_completion("library_sync", "Library Sync", _Done())  # type: ignore[arg-type]
        assert launches == ["library_sync_retry"]
        assert runner._library_sync_was_retry is False

        # A normal (non-retry) successful sync does not launch the viewing record.
        harness2 = Harness(tmp_path / "normal")
        runner2 = background_runner.BackgroundEngineRunner(harness2.service)
        launches2: list[str] = []
        runner2.launch_viewing_record = (  # type: ignore[method-assign]
            lambda *, source="manual": (launches2.append(source) or (True, "queued"))
        )
        runner2._handle_completion("library_sync", "Library Sync", _Done())  # type: ignore[arg-type]
        assert launches2 == []

        # Firing a retry marks the run as a retry; another failure keeps retrying with backoff.
        runner3 = background_runner.BackgroundEngineRunner(Harness(tmp_path / "retry").service)
        started = []
        runner3.launch_library_sync = (  # type: ignore[method-assign]
            lambda *, source="manual": (started.append(source) or (True, "queued"))
        )
        runner3._launch_first_library_sync_retry()
        assert runner3._library_sync_was_retry is True
        assert started == ["first_sync_retry"]

    asyncio.run(scenario())


def test_settings_save_also_launches_pending_viewing_record_with_library_sync(
    tmp_path, monkeypatch
) -> None:
    from fastapi.testclient import TestClient

    import app.main as main_module

    with TestClient(main_module.app) as client:
        app = main_module.app
        runner = app.state.background_runner
        launches: list[tuple[str, str]] = []
        monkeypatch.setattr(
            main_module,
            "apply_runtime_settings",
            lambda app_arg, *, force=False: main_module.current_settings(app_arg, force=force),
        )
        monkeypatch.setattr(v041_lists, "_library_title_count", lambda service: 0)
        monkeypatch.setattr(v041_lists, "_jellyfin_ready", lambda settings: True)
        monkeypatch.setattr(viewing_record, "import_pending", lambda service: True)
        monkeypatch.setattr(
            runner,
            "launch_library_sync",
            lambda *, source="manual": (launches.append(("library_sync", source)) or (True, "queued")),
        )
        monkeypatch.setattr(
            runner,
            "launch_viewing_record",
            lambda *, source="manual": (launches.append(("viewing_record", source)) or (True, "queued")),
        )
        app.state.settings.manager.save_settings(
            {"library_sync_enabled": True, "viewing_record_enabled": True}, []
        )
        settings = main_module.current_settings(app, force=True)
        page = main_module.get_settings_page_or_404("tuning")
        form: dict[str, str] = {"settings_section_slug": "tuning"}
        for field in page.fields:
            if field.input_type == "checkbox":
                if getattr(settings, field.key, False):
                    form[field.key] = "on"
                continue
            form[field.key] = str(getattr(settings, field.key, "") or "")
        response = client.post("/settings/save", data=form, follow_redirects=False)
        assert response.status_code == 303
        assert ("library_sync", "settings_save") in launches
        assert ("viewing_record", "settings_save") in launches
