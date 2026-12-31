import asyncio
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from app.core.scheduler import EngineScheduler
from app.core.settings import Settings


class FakeRunner:
    def __init__(self) -> None:
        self.started: list[str] = []

    async def launch_profile_architect_async(self, username=None) -> tuple[bool, str]:
        self.started.append("profile_architect")
        return True, "queued"

    async def launch_decision_engine_async(self, username=None) -> tuple[bool, str]:
        self.started.append("decision_engine")
        return True, "queued"

    async def launch_library_sync_async(self) -> tuple[bool, str]:
        self.started.append("library_sync")
        return True, "queued"

    async def launch_request_status_sync_async(self, username=None) -> tuple[bool, str]:
        self.started.append("request_status_sync")
        return True, "queued"

    async def launch_stremio_catalog_async(self, username=None) -> tuple[bool, str]:
        self.started.append("stremio_catalog")
        return True, "queued"

    async def launch_heart_requests_async(self) -> tuple[bool, str]:
        self.started.append("heart_requests")
        return True, "queued"

    async def launch_viewing_record_async(self) -> tuple[bool, str]:
        self.started.append("viewing_record")
        return True, "queued"

    async def launch_library_facts_async(self) -> tuple[bool, str]:
        self.started.append("library_facts")
        return True, "queued"


class FakeSettingsManager:
    def __init__(self, current: Settings) -> None:
        self.current = current

    def snapshot(self, *, force: bool = False) -> Settings:
        return self.current


def _settings(tmp_path, **overrides) -> Settings:
    values = {
        "data_dir": tmp_path / "data",
        "profiles_dir": tmp_path / "profiles",
        "logs_dir": tmp_path / "logs",
        "log_file": tmp_path / "logs" / "vanguarr.log",
        "scheduler_enabled": True,
        "timezone": "America/New_York",
        "profile_cron": "15 2 * * 1",
        "decision_cron": "30 3 * * *",
        "library_sync_enabled": True,
        "library_sync_cron": "0 */4 * * *",
        "request_status_sync_enabled": True,
        "request_status_sync_cron": "15 * * * *",
        "stremio_catalog_enabled": True,
        "stremio_catalog_cron": "30 5 * * *",
    }
    values.update(overrides)
    return Settings(**values)


def test_engine_scheduler_registers_toggles_reconfigures_and_shuts_down(tmp_path) -> None:
    async def scenario() -> None:
        runner = FakeRunner()
        manager = FakeSettingsManager(_settings(tmp_path))
        scheduler = EngineScheduler(manager, SimpleNamespace(), runner)

        scheduler.start()
        jobs = {job["id"]: job for job in scheduler.snapshot()}
        # The heart poll job is always registered while the scheduler is on; the poll itself makes no
        # Jellyfin request when no profile has heart requests enabled.
        assert set(jobs) == {
            "profile_architect",
            "decision_engine",
            "library_sync",
            "request_status_sync",
            "stremio_catalog",
            "heart_requests",
            "viewing_record",
            "library_facts",
        }
        internal = scheduler._scheduler
        internal_jobs = {job.id: job for job in internal.get_jobs()}
        trigger = internal_jobs["profile_architect"].trigger
        assert trigger.timezone == ZoneInfo("America/New_York")
        assert "hour='2'" in str(trigger)
        assert "minute='15'" in str(trigger)
        assert "day_of_week='1'" in str(trigger)
        heart_trigger = internal_jobs["heart_requests"].trigger
        assert "minute='*/5'" in str(heart_trigger)

        manager.current = _settings(
            tmp_path,
            library_sync_enabled=False,
            request_status_sync_enabled=False,
            stremio_catalog_enabled=False,
            profile_cron="45 1 * * *",
        )
        scheduler.refresh()
        await asyncio.sleep(0)
        assert internal.running is False
        refreshed = scheduler._scheduler
        assert refreshed is not internal
        refreshed_jobs = {job.id: job for job in refreshed.get_jobs()}
        assert set(refreshed_jobs) == {
            "profile_architect",
            "decision_engine",
            "heart_requests",
            "viewing_record",
            "library_facts",
        }
        assert "hour='1'" in str(refreshed_jobs["profile_architect"].trigger)
        assert "minute='45'" in str(refreshed_jobs["profile_architect"].trigger)

        scheduler.shutdown()
        assert scheduler._scheduler is None
        assert scheduler.snapshot() == [
            {
                "id": "scheduler",
                "name": "Scheduler",
                "trigger": "disabled",
                "next_run_time": None,
            }
        ]

        manager.current = _settings(tmp_path, scheduler_enabled=False)
        scheduler.refresh()
        assert scheduler._scheduler is None
        assert scheduler.snapshot()[0]["trigger"] == "disabled"

    asyncio.run(scenario())
