from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from contextlib import suppress
from typing import Any

from app.core.services import VanguarrService


logger = logging.getLogger("vanguarr.background")

# A failed first Library Sync (empty library, server not reachable) is retried on a short
# interval instead of waiting for the next cron run. The delay doubles per failure up to the
# maximum so an unreachable server is never hammered.
LIBRARY_SYNC_RETRY_SECONDS = 60.0
LIBRARY_SYNC_RETRY_MAX_SECONDS = 900.0


class BackgroundEngineRunner:
    def __init__(self, service: VanguarrService) -> None:
        self.service = service
        self._tasks: dict[str, asyncio.Task[Any]] = {}
        self._library_sync_retry_handle: asyncio.TimerHandle | None = None
        self._library_sync_retry_delay = 0.0
        self._library_sync_was_retry = False

    def launch_profile_architect(
        self,
        username: str | None = None,
        *,
        source: str = "manual",
    ) -> tuple[bool, str]:
        return self._launch(
            engine_name="profile_architect",
            label="Profile Architect",
            target=username,
            source=source,
            job_factory=lambda: self.service.run_profile_architect(username, trigger_source=source),
        )

    async def launch_profile_architect_async(self, username: str | None = None) -> tuple[bool, str]:
        return self.launch_profile_architect(username, source="scheduler")

    def launch_decision_engine(
        self,
        username: str | None = None,
        *,
        source: str = "manual",
    ) -> tuple[bool, str]:
        cleaned_username = str(username or "").strip() or None
        if cleaned_username and not self.service.is_profile_enabled(cleaned_username):
            logger.info("Decision Engine launch skipped because profile=%s is disabled.", cleaned_username)
            self.service.record_operation_event(
                engine="decision_engine",
                username=cleaned_username,
                media_type="profile",
                media_title=f"Decision Engine launch skipped for {cleaned_username}",
                source=source,
                decision="SKIP",
                reasoning=(
                    f"Decision Engine did not start for {cleaned_username} because that profile is disabled "
                    "for live requests."
                ),
                detail_payload={
                    "event": "launch_skipped_disabled_profile",
                    "trigger": source,
                    "target": cleaned_username,
                    "profile_enabled": False,
                },
            )
            return False, f"Decision Engine is disabled for {cleaned_username}. Re-enable the profile to place requests."

        return self._launch(
            engine_name="decision_engine",
            label="Decision Engine",
            target=cleaned_username,
            source=source,
            job_factory=lambda: self.service.run_decision_engine(cleaned_username),
        )

    async def launch_decision_engine_async(self, username: str | None = None) -> tuple[bool, str]:
        return self.launch_decision_engine(username, source="scheduler")

    def launch_suggested_for_you(
        self,
        username: str | None = None,
        *,
        source: str = "manual",
    ) -> tuple[bool, str]:
        return self._launch(
            engine_name="suggested_for_you",
            label="Suggested For You",
            target=username,
            source=source,
            job_factory=lambda: self.service.run_suggested_for_you(username),
        )

    async def launch_suggested_for_you_async(self, username: str | None = None) -> tuple[bool, str]:
        return self.launch_suggested_for_you(username, source="scheduler")

    def launch_stremio_catalog(
        self,
        username: str | None = None,
        *,
        source: str = "manual",
    ) -> tuple[bool, str]:
        return self._launch(
            engine_name="stremio_catalog",
            label="Stremio Catalog",
            target=username,
            source=source,
            job_factory=lambda: self.service.refresh_stremio_catalogs(username),
        )

    async def launch_stremio_catalog_async(self, username: str | None = None) -> tuple[bool, str]:
        return self.launch_stremio_catalog(username, source="scheduler")

    def launch_decision_preview(
        self,
        username: str | None = None,
        *,
        source: str = "manual",
    ) -> tuple[bool, str]:
        return self._launch(
            engine_name="decision_preview",
            label="Decision Dry Run",
            target=username,
            source=source,
            job_factory=lambda: self.service.run_decision_preview(username, trigger_source=source),
        )

    async def launch_decision_preview_async(self, username: str | None = None) -> tuple[bool, str]:
        return self.launch_decision_preview(username, source="scheduler")

    def launch_library_sync(self, *, source: str = "manual") -> tuple[bool, str]:
        return self._launch(
            engine_name="library_sync",
            label="Library Sync",
            target="the Jellyfin library",
            source=source,
            job_factory=lambda: self.service.run_library_sync(trigger_source=source),
        )

    async def launch_library_sync_async(self) -> tuple[bool, str]:
        return self.launch_library_sync(source="scheduler")

    def launch_request_status_sync(
        self,
        username: str | None = None,
        *,
        source: str = "manual",
    ) -> tuple[bool, str]:
        return self._launch(
            engine_name="request_status_sync",
            label="Request Status Sync",
            target=username,
            source=source,
            job_factory=lambda: self.service.run_request_status_sync(username, trigger_source=source),
        )

    async def launch_request_status_sync_async(self, username: str | None = None) -> tuple[bool, str]:
        return self.launch_request_status_sync(username, source="scheduler")

    def launch_heart_requests(self, *, source: str = "manual") -> tuple[bool, str]:
        return self._launch(
            engine_name="heart_requests",
            label="Heart to Seer",
            target=None,
            source=source,
            job_factory=lambda: self.service.run_heart_requests(trigger_source=source),
        )

    async def launch_heart_requests_async(self) -> tuple[bool, str]:
        return self.launch_heart_requests(source="scheduler")

    def launch_viewing_record(self, *, source: str = "manual") -> tuple[bool, str]:
        return self._launch(
            engine_name="viewing_record",
            label="Viewing Record",
            target=None,
            source=source,
            job_factory=lambda: self.service.run_viewing_record(trigger_source=source),
        )

    async def launch_viewing_record_async(self) -> tuple[bool, str]:
        return self.launch_viewing_record(source="scheduler")

    def launch_library_facts(self, *, source: str = "manual") -> tuple[bool, str]:
        return self._launch(
            engine_name="library_facts",
            label="Library Facts",
            target=None,
            source=source,
            job_factory=lambda: self.service.run_library_facts(trigger_source=source),
        )

    async def launch_library_facts_async(self) -> tuple[bool, str]:
        return self.launch_library_facts(source="scheduler")

    def launch_list_reasons(self, *, source: str = "manual") -> tuple[bool, str]:
        return self._launch(
            engine_name="list_reasons",
            label="List Reasons",
            target=None,
            source=source,
            job_factory=lambda: self.service.run_list_reasons(trigger_source=source),
        )

    async def launch_list_reasons_async(self) -> tuple[bool, str]:
        return self.launch_list_reasons(source="scheduler")

    def launch_v041_lists(self, *, source: str = "manual") -> tuple[bool, str]:
        return self._launch(
            engine_name="v041_lists",
            label="V-041 Lists",
            target=None,
            source=source,
            job_factory=lambda: self.service.run_v041_lists(trigger=source),
        )

    async def launch_v041_lists_async(self) -> tuple[bool, str]:
        return self.launch_v041_lists(source="scheduler")

    def is_running(self, engine_name: str) -> bool:
        task = self._tasks.get(engine_name)
        return bool(task and not task.done())

    async def shutdown(self) -> None:
        if self._library_sync_retry_handle is not None:
            self._library_sync_retry_handle.cancel()
            self._library_sync_retry_handle = None
        active_tasks = [task for task in self._tasks.values() if not task.done()]
        if not active_tasks:
            return

        for task in active_tasks:
            task.cancel()

        done, pending = await asyncio.wait(active_tasks, timeout=1.0)
        for task in done:
            with suppress(asyncio.CancelledError):
                try:
                    task.result()
                except Exception:
                    logger.exception("Background engine task surfaced an error during shutdown cleanup.")
        if pending:
            logger.warning("Background shutdown left %s engine task(s) pending.", len(pending))

    def _launch(
        self,
        *,
        engine_name: str,
        label: str,
        target: str | None,
        source: str,
        job_factory: Callable[[], Awaitable[dict[str, Any]]],
    ) -> tuple[bool, str]:
        if engine_name == "library_sync":
            if self._library_sync_retry_handle is not None:
                self._library_sync_retry_handle.cancel()
                self._library_sync_retry_handle = None
            if source != "first_sync_retry":
                self._library_sync_was_retry = False
        existing_task = self._tasks.get(engine_name)
        if existing_task is not None and not existing_task.done():
            logger.info("%s launch skipped because a run is already in progress.", label)
            self.service.record_operation_event(
                engine=engine_name,
                username=str(target or "system"),
                media_type="task",
                media_title=f"{label} launch skipped",
                source=source,
                decision="SKIP",
                reasoning=f"{label} did not start because another run is already in progress.",
                detail_payload={
                    "event": "launch_skipped",
                    "trigger": source,
                    "target": target or "all-users",
                },
            )
            return False, f"{label} is already running."

        task = asyncio.create_task(job_factory(), name=f"vanguarr:{engine_name}")
        self._tasks[engine_name] = task
        task.add_done_callback(lambda finished_task, name=engine_name, title=label: self._handle_completion(name, title, finished_task))

        target_label = target or "all users"
        logger.info("%s queued in the background for target=%s", label, target_label)
        self.service.record_operation_event(
            engine=engine_name,
            username=str(target or "system"),
            media_type="task",
            media_title=f"{label} queued",
            source=source,
            decision="QUEUE",
            reasoning=f"{label} was queued to run in the background for {target_label}.",
            detail_payload={
                "event": "launch_queued",
                "trigger": source,
                "target": target or "all-users",
            },
        )
        return True, f"{label} started in the background for {target_label}."

    def _continue_viewing_record_import(self, result: Any) -> None:
        """Keep running the Playback Reporting import by itself until it has caught up."""
        detail = (result or {}).get("detail") if isinstance(result, dict) else None
        if not isinstance(detail, dict) or not detail.get("import_pending"):
            return
        try:
            from app.core import viewing_record

            if not viewing_record.import_pending(self.service):
                return
        except Exception:  # noqa: BLE001 - a failed check must not break the runner
            return
        started, _message = self.launch_viewing_record(source="import_chain")
        if started:
            logger.info("Playback Reporting import has more rows; another background pass is queued.")

    def _handle_completion(self, engine_name: str, label: str, task: asyncio.Task[Any]) -> None:
        if self._tasks.get(engine_name) is task:
            self._tasks.pop(engine_name, None)

        try:
            result = task.result()
        except asyncio.CancelledError:
            logger.info("%s background task was cancelled during shutdown.", label)
            return
        except Exception:
            logger.exception("%s background task failed unexpectedly.", label)
            return

        summary = str((result or {}).get("summary") or "").strip()
        if summary:
            logger.info("%s background task finished: %s", label, summary)
        else:
            logger.info("%s background task finished.", label)

        if engine_name == "viewing_record":
            self._continue_viewing_record_import(result)
        if engine_name == "library_sync":
            was_retry = self._library_sync_was_retry
            self._library_sync_was_retry = False
            self._retry_first_library_sync_if_needed(result)
            self._kick_library_facts_after_sync(result)
            status_value = (
                str((result or {}).get("status") or "").strip().lower()
                if isinstance(result, dict)
                else ""
            )
            if was_retry and status_value in {"success", "partial"}:
                self._kick_viewing_record_if_import_pending("library_sync_retry")
        if engine_name in {"v041_lists", "suggested_for_you"}:
            self._kick_list_reasons()

    def _kick_list_reasons(self) -> None:
        """Decorate lists after the refresh task has already written and returned."""
        try:
            settings = self.service.settings
            if hasattr(settings, "snapshot"):
                settings = settings.snapshot()
            if not bool(getattr(settings, "list_reasons_enabled", False)):
                return
        except Exception:  # noqa: BLE001 - a broken settings object must not break the runner
            return
        started, _message = self.launch_list_reasons(source="refresh_chain")
        if started:
            logger.info("List refresh finished; a separate list-reasons decoration pass is queued.")

    def _retry_first_library_sync_if_needed(self, result: Any) -> None:
        """Retry a failed first Library Sync (empty library) after a backed-off short delay.

        A successful sync does nothing here even when the library really is empty (0 indexed):
        an empty library must not cause repeated syncs. A filled library also never retries.
        """
        if not isinstance(result, dict):
            return
        status_value = str(result.get("status") or "").strip().lower()
        if status_value not in {"error", "partial"}:
            self._library_sync_retry_delay = 0.0
            return
        try:
            from app.core import v041_lists

            if not v041_lists.library_sync_needed(self.service):
                self._library_sync_retry_delay = 0.0
                return
        except Exception:  # noqa: BLE001 - a failed check must not break the runner
            return
        if self._library_sync_retry_handle is not None:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        if self._library_sync_retry_delay <= 0:
            delay = float(LIBRARY_SYNC_RETRY_SECONDS)
        else:
            delay = min(
                float(self._library_sync_retry_delay) * 2.0,
                float(LIBRARY_SYNC_RETRY_MAX_SECONDS),
            )
        self._library_sync_retry_delay = delay
        logger.info(
            "First Library Sync failed while the library is empty; retrying in %.0f s.",
            delay,
        )
        self._library_sync_retry_handle = loop.call_later(
            delay, self._launch_first_library_sync_retry
        )

    def _launch_first_library_sync_retry(self) -> None:
        self._library_sync_retry_handle = None
        try:
            from app.core import v041_lists

            if not v041_lists.library_sync_needed(self.service):
                return
        except Exception:  # noqa: BLE001 - a failed check must not break the runner
            return
        started, _message = self.launch_library_sync(source="first_sync_retry")
        if started:
            self._library_sync_was_retry = True
            logger.info("Retrying the first Library Sync after its earlier failure.")

    def _kick_viewing_record_if_import_pending(self, source: str = "library_sync") -> None:
        """Start the pending play-history import when the first library sync lands."""
        try:
            from app.core import v041_lists

            started = v041_lists.kickoff_viewing_record_if_import_pending(
                self.service, self, source=source
            )
            if started:
                logger.info(
                    "First Library Sync landed; pending play-history import started (%s).",
                    source,
                )
        except Exception:  # noqa: BLE001 - a failed kick must not break the runner
            return

    def _kick_library_facts_after_sync(self, result: Any) -> None:
        """New titles added by a library sync get their TMDb facts right away."""
        if not isinstance(result, dict):
            return
        try:
            added = int(result.get("added") or 0)
        except (TypeError, ValueError):
            added = 0
        if added <= 0:
            return
        try:
            if not bool(getattr(getattr(self.service, "tmdb", None), "enabled", False)):
                return
        except Exception:  # noqa: BLE001 - a broken TMDb settings object must not break the runner
            return
        started, _message = self.launch_library_facts(source="library_sync")
        if started:
            logger.info("Library Sync added %d title(s); a TMDb facts pass is queued.", added)
