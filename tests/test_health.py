import asyncio

from app.api.base import ConnectionCheck
from app.core import health as health_module
from app.core.health import HealthMonitor


class FakeService:
    def __init__(self, name: str, *, ok: bool = True, delay: float = 0.0, calls: dict[str, int]) -> None:
        self.name = name
        self.ok = ok
        self.delay = delay
        self.calls = calls

    async def test_connection(self) -> ConnectionCheck:
        self.calls[self.name] = self.calls.get(self.name, 0) + 1
        if self.delay:
            await asyncio.sleep(self.delay)
        return ConnectionCheck(service=self.name, ok=self.ok, detail="checked")


def _monitor(calls: dict[str, int], ttl_seconds: int = 300, llm_delay: float = 0.0) -> HealthMonitor:
    return HealthMonitor(
        media_server=FakeService("media_server", calls=calls),
        seer=FakeService("seer", calls=calls),
        tmdb=FakeService("tmdb", calls=calls),
        llm=FakeService("llm", calls=calls, delay=llm_delay),
        ttl_seconds=ttl_seconds,
    )


def test_health_snapshot_caches_until_ttl_expires_and_refreshes_on_force() -> None:
    calls: dict[str, int] = {}
    monitor = _monitor(calls, ttl_seconds=300)

    first = asyncio.run(monitor.snapshot())
    second = asyncio.run(monitor.snapshot())
    assert first is second
    assert calls == {"media_server": 1, "seer": 1, "tmdb": 1, "llm": 1}
    assert first["overall_ok"] is True

    forced = asyncio.run(monitor.snapshot(force=True))
    assert calls == {"media_server": 2, "seer": 2, "tmdb": 2, "llm": 2}
    assert forced["overall_ok"] is True


def test_health_snapshot_expires_after_zero_ttl() -> None:
    calls: dict[str, int] = {}
    monitor = _monitor(calls, ttl_seconds=0)

    asyncio.run(monitor.snapshot())
    asyncio.run(monitor.snapshot())

    assert calls == {"media_server": 2, "seer": 2, "tmdb": 2, "llm": 2}


def test_health_snapshot_marks_a_timed_out_check_down(monkeypatch) -> None:
    calls: dict[str, int] = {}
    seen_timeouts: list[float] = []
    real_wait_for = asyncio.wait_for

    async def fast_wait_for(awaitable, timeout):
        seen_timeouts.append(timeout)
        return await real_wait_for(awaitable, timeout=0.01)

    monkeypatch.setattr(health_module.asyncio, "wait_for", fast_wait_for)
    monitor = _monitor(calls, ttl_seconds=300, llm_delay=0.2)

    payload = asyncio.run(monitor.snapshot())

    assert seen_timeouts == [8, 8, 8, 8]
    assert payload["services"]["media_server"]["ok"] is True
    assert payload["services"]["seer"]["ok"] is True
    assert payload["services"]["tmdb"]["ok"] is True
    assert payload["services"]["llm"]["ok"] is False
    assert payload["services"]["llm"]["state"] == "down"
    assert payload["overall_ok"] is False
