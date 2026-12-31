import asyncio
import pytest
import re
from datetime import datetime, timedelta
from types import SimpleNamespace

from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from app.api.base import ClientConfigError, ExternalServiceError
from app.api.jellyfin import JellyfinClient
from app.core import viewing_record
from app.core.db import Base
from app.core.models import (
    LibraryMedia,
    ListImpression,
    PlaybackSession,
    StremioCatalogItem,
    TaskRun,
    ViewingRecordState,
)
from app.core.services import VanguarrService
from app.core.settings import Settings


USER_ID = "66456a3a-4cd3-46e3-83ce-254e99d4b09a"
USER_N = "66456a3a4cd346e383ce254e99d4b09a"
OTHER_USER_N = "99999999888877776666555544443333"
MOVIE_ITEM_N = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
MOVIE_ITEM = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
OTHER_MOVIE_N = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
OTHER_MOVIE = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
SERIES_N = "cccccccccccccccccccccccccccccccc"
SERIES_ID = "cccccccc-cccc-cccc-cccc-cccccccccccc"
EP1_N = "ddddddddddddddddddddddddddddddd1"
EP2_N = "ddddddddddddddddddddddddddddddd2"
EP3_N = "ddddddddddddddddddddddddddddddd3"
EP4_N = "ddddddddddddddddddddddddddddddd4"

PLUGIN_COLUMNS = [
    "RowId",
    "DateCreated",
    "UserId",
    "ItemId",
    "ItemType",
    "ItemName",
    "PlaybackMethod",
    "ClientName",
    "DeviceName",
    "PlayDuration",
]


class FakeJellyfin:
    def __init__(self) -> None:
        self.users = [
            {"Id": USER_ID, "Name": "alice"},
            {"Id": "11111111-2222-3333-4444-555566667777", "Name": "bob"},
        ]
        self.user_error: Exception | None = None
        self.plugin_available = True
        self.plugin_rows: list[dict[str, object]] = []
        self.query_calls: list[str] = []
        self.sessions: list[dict] = []
        self.session_calls = 0
        self.items: dict[str, dict] = {}
        self.item_calls: list[list[str]] = []

    async def list_users(self):
        if self.user_error is not None:
            raise self.user_error
        return list(self.users)

    async def playback_reporting_query(self, query: str) -> dict:
        self.query_calls.append(query)
        if not self.plugin_available:
            raise ExternalServiceError("Jellyfin returned HTTP 404: Not Found")
        cursor = int(re.search(r"rowid > (\d+)", query).group(1))
        limit = int(re.search(r"LIMIT (\d+)", query).group(1))
        rows = [row for row in self.plugin_rows if int(row["rowid"]) > cursor][:limit]
        if not rows:
            # The plugin answers an empty page with no column names, only this message.
            return {"colums": [], "results": [], "message": "Query executed, no data returned."}
        results = [
            [str(row.get("rowid" if column == "RowId" else column, "")) for column in PLUGIN_COLUMNS]
            for row in rows
        ]
        return {"colums": list(PLUGIN_COLUMNS), "results": results, "message": ""}

    async def get_active_sessions(self):
        self.session_calls += 1
        return list(self.sessions)

    async def get_items_by_ids(self, ids):
        self.item_calls.append(list(ids))
        return [self.items[item_id] for item_id in ids if item_id in self.items]


def plugin_row(
    rowid: int,
    *,
    when: str = "2026-12-30 20:00:00",
    user: str = USER_N,
    item: str = MOVIE_ITEM_N,
    item_type: str = "Movie",
    name: str = "The Matrix",
    duration: int | str = 7200,
    device: str = "Living Room TV",
    client: str = "Jellyfin Web",
    method: str = "DirectPlay",
) -> dict[str, object]:
    return {
        "rowid": rowid,
        "DateCreated": when,
        "UserId": user,
        "ItemId": item,
        "ItemType": item_type,
        "ItemName": name,
        "PlaybackMethod": method,
        "ClientName": client,
        "DeviceName": device,
        "PlayDuration": duration,
    }


def item_detail(
    item_id: str,
    *,
    runtime: int = 7200,
    series_id: str = "",
    series_name: str = "",
    item_type: str = "Movie",
    name: str = "",
) -> dict:
    detail: dict = {
        "Id": item_id,
        "Type": item_type,
        "RunTimeTicks": runtime * viewing_record.TICKS_PER_SECOND,
        "Name": name,
    }
    if series_id:
        detail["SeriesId"] = series_id
        detail["SeriesName"] = series_name
    return detail


class Harness:
    def __init__(self, tmp_path, **overrides) -> None:
        tmp_path.mkdir(parents=True, exist_ok=True)
        values = {
            "data_dir": tmp_path / "data",
            "profiles_dir": tmp_path / "profiles",
            "logs_dir": tmp_path / "logs",
            "log_file": tmp_path / "logs" / "vanguarr.log",
            "timezone": "America/New_York",
            "jellyfin_base_url": "http://jellyfin.test",
            "jellyfin_api_key": "test-key",
        }
        values.update(overrides)
        self.tmp_path = tmp_path
        self.settings = Settings(**values)
        self.engine = create_engine(
            f"sqlite:///{tmp_path / 'vanguarr.db'}",
            connect_args={"check_same_thread": False},
        )
        Base.metadata.create_all(bind=self.engine)
        self.session_factory = sessionmaker(
            bind=self.engine, autoflush=False, autocommit=False, expire_on_commit=False
        )
        self.jf = FakeJellyfin()
        self.service = VanguarrService(
            settings=self.settings,
            media_server=SimpleNamespace(),
            seer=SimpleNamespace(),
            tmdb=SimpleNamespace(enabled=False),
            llm=SimpleNamespace(),
            session_factory=self.session_factory,
        )
        self.service._jellyfin_client = lambda: self.jf  # type: ignore[method-assign]

    def run(self, now: datetime | None = None) -> dict:
        return asyncio.run(self.service.run_viewing_record(trigger_source="test", now=now))

    def rows(self, model, **filters) -> list:
        with self.session_factory() as session:
            stmt = select(model)
            for key, value in filters.items():
                stmt = stmt.where(getattr(model, key) == value)
            return list(session.scalars(stmt))

    def add_library_item(self, item_id: str, *, tmdb_id: int, media_type: str = "movie") -> None:
        with self.session_factory() as session:
            session.add(
                LibraryMedia(
                    source_provider="jellyfin",
                    media_server_id=item_id,
                    media_type=media_type,
                    title="Library title",
                    state="available",
                    tmdb_id=tmdb_id,
                )
            )
            session.commit()


# ---------------------------------------------------------------------------
# Plugin import and cleaning


def test_plugin_import_cleans_rows_and_keeps_a_cursor(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.jf.plugin_rows = [
        plugin_row(1, when="2026-12-30 20:00:00", duration=7200),
        plugin_row(2, when="2026-12-29 20:00:00", duration=-120, name="Negative"),
        plugin_row(3, when="2026-12-29 19:00:00", item_type="TvChannel", item="eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee", name="News", duration=3600),
        plugin_row(4, when="2026-12-28 20:00:00", item_type="Movie", item=OTHER_MOVIE_N, name="Short", duration=30),
        plugin_row(5, when="2026-12-28 18:00:00", user=OTHER_USER_N, name="Unknown user"),
        plugin_row(6, when="not a date", name="Bad date"),
    ]

    result = harness.run(datetime(2026, 12, 31, 12, 0, 0))
    assert result["status"] == "success"
    sessions = harness.rows(PlaybackSession)
    assert len(sessions) == 4

    matrix = next(row for row in sessions if row.title == "The Matrix")
    assert matrix.source == "playback_reporting"
    assert matrix.source_key == "pr:1"
    assert matrix.username == "alice"
    assert matrix.item_id == MOVIE_ITEM
    assert matrix.kind == "movie"
    # Stored in UTC; the plugin timestamp is server-local (the Vanguarr timezone, America/New_York).
    assert matrix.started_at == datetime(2026, 12, 31, 1, 0, 0)
    assert matrix.duration_seconds == 7200
    assert matrix.device == "Living Room TV"
    assert matrix.is_invalid is False and matrix.is_tiny is False

    negative = next(row for row in sessions if row.title == "Negative")
    assert negative.is_invalid is True

    live = next(row for row in sessions if row.title == "News")
    assert live.kind == "live_tv"

    short = next(row for row in sessions if row.title == "Short")
    assert short.is_tiny is True

    detail = result["detail"]["plugin"]
    assert detail["imported"] == 4
    assert detail["unknown_user"] == 1
    assert detail["invalid_date"] == 1

    with harness.session_factory() as session:
        state = {row.key: row.value for row in session.scalars(select(ViewingRecordState))}
    assert state["playback_reporting_rowid"] == "6"
    assert state["playback_reporting_status"] == "available"

    # A second run starts after rowid 6 and imports nothing new.
    again = harness.run(datetime(2026, 12, 31, 12, 5, 0))
    assert again["detail"]["plugin"]["rows_seen"] == 0
    assert len(harness.rows(PlaybackSession)) == 4
    assert len(harness.jf.query_calls) == 2
    assert "rowid > 6" in harness.jf.query_calls[1]


def test_plugin_reads_through_the_plugin_http_api_only(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.jf.plugin_rows = [plugin_row(1)]
    harness.run(datetime(2026, 12, 31, 12, 0, 0))

    assert len(harness.jf.query_calls) == 1
    query = harness.jf.query_calls[0]
    assert query.startswith("SELECT rowid AS RowId, DateCreated, UserId, ItemId, ItemType, ItemName,")
    assert "FROM PlaybackActivity" in query
    for forbidden in ("PRAGMA", "ATTACH", "INSERT", "UPDATE", "DELETE", "DROP", "sqlite_master"):
        assert forbidden not in query.upper()


def test_without_the_plugin_sessions_are_recorded_from_active_sessions(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.jf.plugin_available = False
    t0 = datetime(2026, 12, 30, 20, 10, 0)
    harness.jf.sessions = [
        {
            "Id": "session-1",
            "UserId": USER_ID,
            "UserName": "alice",
            "DeviceName": "Living Room TV",
            "Client": "Jellyfin Web",
            "NowPlayingItem": {
                "Id": MOVIE_ITEM,
                "Name": "The Matrix",
                "Type": "Movie",
                "RunTimeTicks": 7200 * viewing_record.TICKS_PER_SECOND,
            },
            "PlayState": {"PositionTicks": 600 * viewing_record.TICKS_PER_SECOND},
        }
    ]

    first = harness.run(t0)
    assert first["detail"]["source"] == "vanguarr"
    sessions = harness.rows(PlaybackSession)
    assert len(sessions) == 1
    row = sessions[0]
    assert row.source == "vanguarr"
    assert row.is_open is True
    assert row.started_at == t0 - timedelta(seconds=600)
    assert row.duration_seconds == 600
    assert row.runtime_seconds == 7200
    assert row.kind == "movie"

    # Next poll, the same session is 60 seconds further in.
    harness.jf.sessions[0]["PlayState"]["PositionTicks"] = 660 * viewing_record.TICKS_PER_SECOND
    harness.run(t0 + timedelta(seconds=60))
    rows = harness.rows(PlaybackSession)
    assert len(rows) == 1
    assert rows[0].duration_seconds == 660
    assert rows[0].is_open is True

    # The session ends between polls: the row is closed, not dropped.
    harness.jf.sessions = []
    harness.run(t0 + timedelta(seconds=120))
    rows = harness.rows(PlaybackSession)
    assert len(rows) == 1
    assert rows[0].is_open is False
    assert rows[0].duration_seconds == 660


# ---------------------------------------------------------------------------
# Aggregates


def test_viewing_record_aggregates_per_person_and_title(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.jf.items = {
        MOVIE_ITEM: item_detail(MOVIE_ITEM, runtime=7200),
        OTHER_MOVIE: item_detail(OTHER_MOVIE, runtime=7200),
        f"{EP1_N[:8]}-{EP1_N[8:12]}-{EP1_N[12:16]}-{EP1_N[16:20]}-{EP1_N[20:]}": item_detail(
            f"{EP1_N[:8]}-{EP1_N[8:12]}-{EP1_N[12:16]}-{EP1_N[16:20]}-{EP1_N[20:]}",
            runtime=3600,
            series_id=SERIES_ID,
            series_name="Band of Brothers",
            item_type="Episode",
            name="Currahee",
        ),
        f"{EP2_N[:8]}-{EP2_N[8:12]}-{EP2_N[12:16]}-{EP2_N[16:20]}-{EP2_N[20:]}": item_detail(
            f"{EP2_N[:8]}-{EP2_N[8:12]}-{EP2_N[12:16]}-{EP2_N[16:20]}-{EP2_N[20:]}",
            runtime=3600,
            series_id=SERIES_ID,
            series_name="Band of Brothers",
            item_type="Episode",
            name="Day of Days",
        ),
        f"{EP3_N[:8]}-{EP3_N[8:12]}-{EP3_N[12:16]}-{EP3_N[16:20]}-{EP3_N[20:]}": item_detail(
            f"{EP3_N[:8]}-{EP3_N[8:12]}-{EP3_N[12:16]}-{EP3_N[16:20]}-{EP3_N[20:]}",
            runtime=3600,
            series_id=SERIES_ID,
            series_name="Band of Brothers",
            item_type="Episode",
            name="Carentan",
        ),
        f"{EP4_N[:8]}-{EP4_N[8:12]}-{EP4_N[12:16]}-{EP4_N[16:20]}-{EP4_N[20:]}": item_detail(
            f"{EP4_N[:8]}-{EP4_N[8:12]}-{EP4_N[12:16]}-{EP4_N[16:20]}-{EP4_N[20:]}",
            runtime=3600,
            series_id=SERIES_ID,
            series_name="Band of Brothers",
            item_type="Episode",
            name="Replacements",
        ),
    }
    harness.jf.plugin_rows = [
        # Saturday evening movie, watched to the end, on the TV.
        plugin_row(1, when="2026-12-26 20:00:00", duration=7200, device="Living Room TV"),
        # A second complete watch of the same movie on Wednesday, on the laptop.
        plugin_row(2, when="2026-12-30 19:00:00", duration=7200, device="Laptop"),
        # A partial watch of another movie (30%).
        plugin_row(3, when="2026-12-30 21:00:00", item=OTHER_MOVIE_N, name="Heat", duration=2160, device="Laptop"),
        # Three episodes in one sitting, then one the next night.
        plugin_row(4, when="2026-12-29 20:00:00", item=EP1_N, item_type="Episode", name="Currahee", duration=3600),
        plugin_row(5, when="2026-12-29 21:00:00", item=EP2_N, item_type="Episode", name="Day of Days", duration=3600),
        plugin_row(6, when="2026-12-29 22:00:00", item=EP3_N, item_type="Episode", name="Carentan", duration=3600),
        plugin_row(7, when="2026-12-30 20:00:00", item=EP4_N, item_type="Episode", name="Replacements", duration=3600),
    ]
    now = datetime(2027, 1, 1, 12, 0, 0)
    harness.run(now)

    record = harness.service.get_viewing_record("alice")
    alice = record["people"]["alice"]
    titles = {item["title"]: item for item in alice["titles"]}
    assert record["timezone"] == "America/New_York"

    matrix = titles["The Matrix"]
    assert matrix["media_type"] == "movie"
    assert matrix["minutes"] == 240.0
    assert matrix["sessions"] == 2
    assert matrix["share_finished"] == 1.0
    assert matrix["status"] == "finished"
    assert matrix["rewatches"] == 1
    assert matrix["first_watched"] == datetime(2026, 12, 27, 1, 0, 0).isoformat()
    assert matrix["last_watched"] == datetime(2026, 12, 31, 0, 0, 0).isoformat()
    assert matrix["usual_hours"] == [19, 20]
    # Saturday (weekend) and Wednesday (weekday) in local time.
    assert matrix["weekend_minutes"] == 120.0
    assert matrix["weekday_minutes"] == 120.0
    assert matrix["weekend_share"] == 0.5
    assert matrix["devices"] == [
        {"device": "Laptop", "minutes": 120.0},
        {"device": "Living Room TV", "minutes": 120.0},
    ]

    heat = titles["Heat"]
    assert heat["share_finished"] == 0.3
    assert heat["status"] == "paused"
    assert heat["rewatches"] == 0

    show = titles["Band of Brothers"]
    assert show["media_type"] == "tv"
    assert show["episodes_per_sitting"] == 2.0
    assert show["sittings"] == 2
    assert show["minutes"] == 240.0

    assert alice["summary"]["titles"] == 3
    assert alice["summary"]["finished_titles"] >= 1
    assert alice["summary"]["paused_titles"] == 1

    # More than a month later, the partial watch is dropped rather than paused.
    later = viewing_record.build_viewing_record(
        harness.service, "alice", now=datetime(2027, 2, 20, 12, 0, 0)
    )
    assert {item["title"]: item for item in later["people"]["alice"]["titles"]}["Heat"]["status"] == "dropped"


def test_item_details_backfill_fills_every_pending_item_in_one_run(tmp_path) -> None:
    harness = Harness(tmp_path)
    total = 310  # more than the old 300-sessions-per-run cap
    with harness.session_factory() as session:
        for index in range(total):
            item_id = f"bbbbbbbb-bbbb-bbbb-bbbb-{index:012d}"
            session.add(
                PlaybackSession(
                    source="playback_reporting",
                    source_key=f"pr:{index + 1}",
                    username="alice",
                    item_id=item_id,
                    item_type="Movie",
                    kind="movie",
                    title=f"Movie {index}",
                    started_at=datetime(2026, 12, 30, 20, 0, 0),
                    duration_seconds=3600,
                )
            )
            harness.jf.items[item_id] = item_detail(item_id, runtime=7200)
        session.commit()
    assert viewing_record.count_pending_item_details(harness.service) == total

    result = harness.run(datetime(2026, 12, 31, 12, 0, 0))
    assert result["status"] == "success"
    assert result["detail"]["metadata_resolved"] == total
    assert viewing_record.count_pending_item_details(harness.service) == 0
    sessions = harness.rows(PlaybackSession)
    assert all(row.runtime_seconds == 7200 for row in sessions)
    # Distinct items were looked up in batches of 50.
    assert len(harness.jf.item_calls) == (total + 49) // 50
    assert all(len(batch) <= 50 for batch in harness.jf.item_calls)


def test_absent_item_ids_are_marked_not_found_so_the_fill_completes(tmp_path) -> None:
    harness = Harness(tmp_path)
    present = "eeeeeeee-eeee-eeee-eeee-000000000001"
    present2 = "eeeeeeee-eeee-eeee-eeee-000000000002"
    deleted = "eeeeeeee-eeee-eeee-eeee-000000000003"
    with harness.session_factory() as session:
        for index, item_id in enumerate((present, present2, deleted)):
            session.add(
                PlaybackSession(
                    source="playback_reporting",
                    source_key=f"pr:absent:{index}",
                    username="alice",
                    item_id=item_id,
                    item_type="Movie",
                    kind="movie",
                    title=f"Film {index}",
                    started_at=datetime(2026, 12, 30, 20, 0, 0),
                    duration_seconds=3600,
                )
            )
        session.commit()
    # Jellyfin only returns two of the three items; the third was deleted from the server.
    harness.jf.items[present] = item_detail(present, runtime=7200)
    harness.jf.items[present2] = item_detail(present2, runtime=5400)
    assert viewing_record.count_pending_item_details(harness.service) == 3

    result = harness.run(datetime(2026, 12, 31, 12, 0, 0))
    assert result["status"] == "success"
    rows = {row.item_id: row for row in harness.rows(PlaybackSession)}
    assert rows[present].runtime_seconds == 7200
    assert rows[present2].runtime_seconds == 5400
    assert rows[deleted].runtime_seconds == 0  # not-found marker, not a permanent NULL
    assert viewing_record.count_pending_item_details(harness.service) == 0
    assert harness.service.get_v041_fill_status()["details_pending"] == 0


def test_all_absent_and_mixed_batches_both_reach_fill_completion(tmp_path) -> None:
    harness = Harness(tmp_path)
    total = 120  # batches of 50: mixed, then all absent, then mixed
    ids = [f"eeeeeeee-eeee-eeee-eeee-{index:012d}" for index in range(total)]
    with harness.session_factory() as session:
        for index, item_id in enumerate(ids):
            session.add(
                PlaybackSession(
                    source="playback_reporting",
                    source_key=f"pr:batch:{index}",
                    username="alice",
                    item_id=item_id,
                    item_type="Movie",
                    kind="movie",
                    title=f"Film {index}",
                    started_at=datetime(2026, 12, 30, 20, 0, 0),
                    duration_seconds=3600,
                )
            )
        session.commit()
    present_ids = set(ids[:45]) | set(ids[100:])  # 5 absent in batch 1, all 50 absent in batch 2
    for item_id in present_ids:
        harness.jf.items[item_id] = item_detail(item_id, runtime=6000)

    result = harness.run(datetime(2026, 12, 31, 12, 0, 0))
    assert result["status"] == "success"
    assert len(harness.jf.item_calls) == 3
    rows = {row.item_id: row for row in harness.rows(PlaybackSession)}
    assert all(rows[i].runtime_seconds == 6000 for i in present_ids)
    assert all(rows[i].runtime_seconds == 0 for i in ids if i not in present_ids)
    assert viewing_record.count_pending_item_details(harness.service) == 0
    assert harness.service.get_v041_fill_status()["details_pending"] == 0


def test_capped_import_is_pending_until_the_import_catches_up(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(viewing_record, "PLUGIN_PAGE_SIZE", 2)
    monkeypatch.setattr(viewing_record, "MAX_PLUGIN_ROWS_PER_RUN", 2)
    harness = Harness(tmp_path)
    for rowid in range(1, 6):  # 5 rows: 2 + 2 capped, then a short page finishes it
        harness.jf.plugin_rows.append(plugin_row(rowid))

    # Missing import state counts as pending (fail closed until a pass confirms it).
    assert viewing_record.import_pending(harness.service) is True

    first = harness.run(datetime(2026, 12, 31, 12, 0, 0))
    assert first["status"] == "success"
    assert first["detail"]["plugin"]["imported"] == 2
    assert first["detail"]["import_pending"] is True
    assert "More Playback Reporting rows remain" in first["summary"]
    assert viewing_record.import_pending(harness.service) is True

    second = harness.run(datetime(2026, 12, 31, 12, 5, 0))
    assert second["detail"]["plugin"]["imported"] == 2
    assert second["detail"]["import_pending"] is True
    assert viewing_record.import_pending(harness.service) is True

    third = harness.run(datetime(2026, 12, 31, 12, 10, 0))
    assert third["detail"]["plugin"]["imported"] == 1
    assert third["detail"]["import_pending"] is False
    assert viewing_record.import_pending(harness.service) is False
    assert len(harness.rows(PlaybackSession)) == 5
    assert viewing_record.count_pending_item_details(harness.service) == 0


def test_background_runner_keeps_importing_by_itself_until_caught_up(tmp_path, monkeypatch) -> None:
    from app.core.background_runner import BackgroundEngineRunner

    monkeypatch.setattr(viewing_record, "PLUGIN_PAGE_SIZE", 2)
    monkeypatch.setattr(viewing_record, "MAX_PLUGIN_ROWS_PER_RUN", 2)
    harness = Harness(tmp_path)
    for rowid in range(1, 6):
        harness.jf.plugin_rows.append(plugin_row(rowid))

    async def scenario() -> None:
        runner = BackgroundEngineRunner(harness.service)
        started, _message = runner.launch_viewing_record(source="test")
        assert started
        for _ in range(200):
            task = runner._tasks.get("viewing_record")
            if task is None:
                await asyncio.sleep(0.01)
                if not viewing_record.import_pending(harness.service):
                    break
                continue
            await task
            await asyncio.sleep(0)

    asyncio.run(scenario())
    assert viewing_record.import_pending(harness.service) is False
    assert len(harness.rows(PlaybackSession)) == 5
    # Three passes were chained by the runner itself (2 + 2 + 1 rows), then it stopped.
    assert len(harness.rows(TaskRun, engine="viewing_record")) == 3


def test_fallback_without_playback_reporting_marks_the_import_complete(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.jf.plugin_available = False
    result = harness.run(datetime(2026, 12, 31, 12, 0, 0))
    assert result["status"] == "success"
    assert result["detail"]["import_pending"] is False
    assert viewing_record.import_pending(harness.service) is False


def test_busy_plugin_query_retries_once_and_recovers(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(viewing_record, "PLUGIN_BUSY_RETRY_SECONDS", 0.0)
    harness = Harness(tmp_path)
    harness.jf.plugin_rows.append(plugin_row(1))
    original = harness.jf.playback_reporting_query
    calls = {"count": 0}

    async def busy_then_ok(query: str) -> dict:
        calls["count"] += 1
        if calls["count"] == 1:
            raise ExternalServiceError("Jellyfin returned HTTP 500: database is locked")
        return await original(query)

    harness.jf.playback_reporting_query = busy_then_ok  # type: ignore[method-assign]

    result = harness.run(datetime(2026, 12, 31, 12, 0, 0))
    assert result["status"] == "success"
    assert result["detail"]["plugin"]["imported"] == 1
    assert calls["count"] == 2  # one busy answer, one retry, then the page was read
    assert len(harness.rows(PlaybackSession)) == 1
    tasks = harness.rows(TaskRun, engine="viewing_record")
    assert tasks[-1].status == "success"


def test_busy_plugin_query_twice_skips_quietly_and_next_run_proceeds(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(viewing_record, "PLUGIN_BUSY_RETRY_SECONDS", 0.0)
    harness = Harness(tmp_path)
    harness.jf.plugin_rows.append(plugin_row(1))
    original = harness.jf.playback_reporting_query
    busy = {"on": True, "calls": 0}

    async def flaky(query: str) -> dict:
        busy["calls"] += 1
        if busy["on"]:
            raise ExternalServiceError("Jellyfin returned HTTP 500: database is locked")
        return await original(query)

    harness.jf.playback_reporting_query = flaky  # type: ignore[method-assign]

    first = harness.run(datetime(2026, 12, 31, 12, 0, 0))
    assert first["status"] == "success"
    assert first["detail"]["busy_skipped"] is True
    assert busy["calls"] == 2  # the original attempt and exactly one retry
    assert harness.rows(PlaybackSession) == []
    assert harness.jf.session_calls == 0  # a busy answer does not fall back to Sessions
    tasks = harness.rows(TaskRun, engine="viewing_record")
    assert tasks[-1].status == "success"  # never reported as failed
    assert "busy" in (tasks[-1].summary or "").lower()

    # The next scheduled run proceeds normally once the plugin answers again.
    busy["on"] = False
    second = harness.run(datetime(2026, 12, 31, 12, 5, 0))
    assert second["status"] == "success"
    assert second["detail"].get("busy_skipped") is None
    assert second["detail"]["plugin"]["imported"] == 1
    assert len(harness.rows(PlaybackSession)) == 1


def test_non_busy_plugin_errors_keep_their_behaviour(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.jf.plugin_available = False  # HTTP 404: keeps the Sessions fallback
    result = harness.run(datetime(2026, 12, 31, 12, 0, 0))
    assert result["status"] == "success"
    assert harness.jf.session_calls == 1

    harness2 = Harness(tmp_path / "other")
    harness2.jf.plugin_rows.append(plugin_row(1))

    async def server_error(query: str) -> dict:
        raise ExternalServiceError("Jellyfin returned HTTP 500: internal server error")

    harness2.jf.playback_reporting_query = server_error  # type: ignore[method-assign]
    with pytest.raises(ExternalServiceError):
        harness2.run(datetime(2026, 12, 31, 12, 0, 0))
    tasks = harness2.rows(TaskRun, engine="viewing_record")
    assert tasks[-1].status == "failed"


def test_autoplay_chains_are_flagged(tmp_path) -> None:
    harness = Harness(tmp_path, timezone="UTC")
    episodes = {
        f"{EP1_N[:8]}-{EP1_N[8:12]}-{EP1_N[12:16]}-{EP1_N[16:20]}-{EP1_N[20:]}": item_detail(
            f"{EP1_N[:8]}-{EP1_N[8:12]}-{EP1_N[12:16]}-{EP1_N[16:20]}-{EP1_N[20:]}",
            runtime=3600,
            series_id=SERIES_ID,
            series_name="Show",
            item_type="Episode",
        ),
        f"{EP2_N[:8]}-{EP2_N[8:12]}-{EP2_N[12:16]}-{EP2_N[16:20]}-{EP2_N[20:]}": item_detail(
            f"{EP2_N[:8]}-{EP2_N[8:12]}-{EP2_N[12:16]}-{EP2_N[16:20]}-{EP2_N[20:]}",
            runtime=3600,
            series_id=SERIES_ID,
            series_name="Show",
            item_type="Episode",
        ),
    }
    harness.jf.items = episodes
    harness.jf.plugin_rows = [
        plugin_row(1, when="2026-12-30 20:00:00", item=EP1_N, item_type="Episode", duration=3600),
        # Starts 30 seconds after the first episode ends: autoplay.
        plugin_row(2, when="2026-12-30 21:00:30", item=EP2_N, item_type="Episode", duration=3600),
    ]
    harness.run(datetime(2026, 12, 31, 12, 0, 0))
    rows = sorted(harness.rows(PlaybackSession), key=lambda row: row.started_at)
    assert rows[0].is_autoplay is False
    assert rows[1].is_autoplay is True


def test_retention_purges_old_rows_and_zero_keeps_everything(tmp_path) -> None:
    harness = Harness(tmp_path, viewing_record_retention_days=365)
    now = datetime(2026, 12, 31, 12, 0, 0)
    old = now - timedelta(days=400)
    harness.jf.plugin_rows = [
        plugin_row(1, when=old.strftime("%Y-%m-%d %H:%M:%S"), duration=7200),
        plugin_row(2, when="2026-12-30 20:00:00", item=OTHER_MOVIE_N, name="Heat", duration=7200),
    ]
    harness.run(now)
    rows = harness.rows(PlaybackSession)
    assert [row.title for row in rows] == ["Heat"]

    # Zero keeps every row forever.
    harness_zero = Harness(tmp_path / "zero", viewing_record_retention_days=0)
    harness_zero.jf.plugin_rows = [
        plugin_row(1, when=(now - timedelta(days=5000)).strftime("%Y-%m-%d %H:%M:%S"))
    ]
    harness_zero.run(now)
    assert len(harness_zero.rows(PlaybackSession)) == 1

    # The setting never drops below 30 days unless it is exactly 0.
    assert Settings(viewing_record_retention_days=5).viewing_record_retention_days == 30
    assert Settings(viewing_record_retention_days=0).viewing_record_retention_days == 0


# ---------------------------------------------------------------------------
# What the lists showed (part 6 recording) and linking later plays


def test_list_impressions_record_what_was_shown(tmp_path) -> None:
    harness = Harness(tmp_path)
    t0 = datetime(2026, 12, 20, 12, 0, 0)
    entries = [
        {"media_type": "movie", "title": "The Matrix", "tmdb_id": 603, "rank": 2},
        {"media_type": "movie", "title": "Heat", "tmdb_id": 949, "rank": 1},
    ]
    assert viewing_record.record_list_impressions(harness.service, "alice", "suggested_movies", entries, shown_at=t0) == 2

    impressions = {row.title: row for row in harness.rows(ListImpression)}
    assert impressions["The Matrix"].title_key == "tmdb:603"
    assert impressions["The Matrix"].first_shown_at == t0
    assert impressions["The Matrix"].times_shown == 1
    assert impressions["The Matrix"].best_rank == 2
    assert impressions["Heat"].best_rank == 1

    later = t0 + timedelta(days=1)
    viewing_record.record_list_impressions(
        harness.service,
        "alice",
        "suggested_movies",
        [
            {"media_type": "movie", "title": "The Matrix", "tmdb_id": 603, "rank": 1},
            {"media_type": "movie", "title": "Heat", "tmdb_id": 949, "rank": 4},
        ],
        shown_at=later,
    )
    impressions = {row.title: row for row in harness.rows(ListImpression)}
    matrix = impressions["The Matrix"]
    assert matrix.first_shown_at == t0
    assert matrix.last_shown_at == later
    assert matrix.times_shown == 2
    assert matrix.last_rank == 1
    assert matrix.best_rank == 1
    assert impressions["Heat"].best_rank == 1
    assert impressions["Heat"].last_rank == 4


def test_suggested_and_stremio_snapshots_record_their_shown_lists(tmp_path) -> None:
    harness = Harness(tmp_path)
    candidates = [
        {"media_type": "movie", "title": "The Matrix", "external_ids": {"tmdb": "603"}},
        {"media_type": "tv", "title": "Severance", "external_ids": {"tmdb": "95396"}},
        {"media_type": "movie", "title": "Heat", "external_ids": {"tmdb": "949"}},
        {"media_type": "unknown", "title": "Skipped"},
    ]
    assert viewing_record.record_suggested_impressions(harness.service, "alice", candidates) == 3
    rows = {(row.list_key, row.title): row for row in harness.rows(ListImpression)}
    assert set(rows) == {
        ("suggested_movies", "The Matrix"),
        ("suggested_movies", "Heat"),
        ("suggested_shows", "Severance"),
    }
    assert rows[("suggested_movies", "Heat")].last_rank == 2
    assert rows[("suggested_shows", "Severance")].last_rank == 1

    stremio_rows = [
        StremioCatalogItem(
            created_at=datetime(2026, 12, 30),
            updated_at=datetime(2026, 12, 30),
            username="alice",
            rank=1,
            stremio_type="movie",
            media_type="movie",
            imdb_id="tt0133093",
            tmdb_id=603,
            title="The Matrix",
        ),
        StremioCatalogItem(
            created_at=datetime(2026, 12, 30),
            updated_at=datetime(2026, 12, 30),
            username="alice",
            rank=2,
            stremio_type="series",
            media_type="tv",
            imdb_id="tt11280740",
            tmdb_id=95396,
            title="Severance",
        ),
    ]
    assert viewing_record.record_stremio_impressions(harness.service, "alice", stremio_rows) == 2
    stremio = {(row.list_key, row.title): row for row in harness.rows(ListImpression) if row.list_key.startswith("stremio")}
    assert set(stremio) == {("stremio_movies", "The Matrix"), ("stremio_shows", "Severance")}
    assert stremio[("stremio_movies", "The Matrix")].imdb_id == "tt0133093"


def test_a_later_play_links_to_the_impression_that_showed_it(tmp_path) -> None:
    harness = Harness(tmp_path, timezone="UTC")
    harness.add_library_item(MOVIE_ITEM, tmdb_id=603)
    shown_at = datetime(2026, 12, 20, 12, 0, 0)
    viewing_record.record_list_impressions(
        harness.service,
        "alice",
        "suggested_movies",
        [
            {"media_type": "movie", "title": "The Matrix", "tmdb_id": 603, "rank": 1},
            {"media_type": "movie", "title": "Heat", "tmdb_id": 949, "rank": 2},
            {"media_type": "movie", "title": "No tmdb match here", "rank": 3},
        ],
        shown_at=shown_at,
    )
    # A play from before the list was shown never links.
    harness.jf.plugin_rows = [
        plugin_row(1, when="2026-12-19 20:00:00", duration=7200),
    ]
    harness.run(datetime(2026, 12, 19, 23, 0, 0))
    assert not [row for row in harness.rows(ListImpression) if row.played_at is not None]

    # A play after the showing links to the impression; the other titles stay unplayed.
    harness.jf.plugin_rows.append(plugin_row(2, when="2026-12-21 20:00:00", duration=7200))
    harness.run(datetime(2026, 12, 21, 23, 0, 0))
    impressions = {row.title: row for row in harness.rows(ListImpression)}
    assert impressions["The Matrix"].played_at == datetime(2026, 12, 21, 20, 0, 0)
    assert impressions["The Matrix"].played_session_pk is not None
    assert impressions["Heat"].played_at is None
    assert impressions["No tmdb match here"].played_at is None


def test_a_play_without_tmdb_matches_by_title(tmp_path) -> None:
    harness = Harness(tmp_path, timezone="UTC")
    shown_at = datetime(2026, 12, 20, 12, 0, 0)
    viewing_record.record_list_impressions(
        harness.service,
        "alice",
        "suggested_movies",
        [{"media_type": "movie", "title": "Heat", "rank": 1}],
        shown_at=shown_at,
    )
    harness.jf.plugin_rows = [plugin_row(1, when="2026-12-21 20:00:00", name="Heat", duration=7200)]
    harness.run(datetime(2026, 12, 21, 23, 0, 0))
    heat = harness.rows(ListImpression)[0]
    assert heat.title_key == "name:movie:heat"
    assert heat.played_at == datetime(2026, 12, 21, 20, 0, 0)


# ---------------------------------------------------------------------------
# Settings, job wiring and client helpers


def test_settings_defaults_switch_and_page(tmp_path) -> None:
    defaults = Settings()
    assert defaults.viewing_record_enabled is True
    assert defaults.viewing_record_retention_days == 730
    assert defaults.viewing_record_cron == "*/5 * * * *"

    harness = Harness(tmp_path, viewing_record_enabled=False)
    result = harness.run(datetime(2026, 12, 31, 12, 0, 0))
    assert result["status"] == "disabled"
    assert harness.jf.query_calls == []
    assert harness.jf.session_calls == 0
    assert harness.rows(PlaybackSession) == []
    assert harness.rows(TaskRun, engine="viewing_record") == []

    from app.main import app

    with TestClient(app) as client:
        response = client.get("/settings/viewing-record")
        assert response.status_code == 200
        assert "Viewing Record Enabled" in response.text
        assert "Viewing Record Retention Days" in response.text
        assert "Playback Reporting plugin" in response.text

        status = client.get("/api/settings/viewing-record/status")
        assert status.status_code == 200
        assert status.json()["ok"] is True
        assert "sessions_total" in status.json()["snapshot"]


def test_snapshot_counts_cleaned_rows(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.jf.plugin_rows = [
        plugin_row(1, duration=7200),
        plugin_row(2, duration=-5, item=OTHER_MOVIE_N, name="Bad"),
        plugin_row(3, duration=20, item=OTHER_MOVIE_N, name="Tiny"),
        plugin_row(4, item_type="TvChannel", name="Channel", item="eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"),
    ]
    harness.run(datetime(2026, 12, 31, 12, 0, 0))
    snapshot = harness.service.get_viewing_record_snapshot()
    assert snapshot["enabled"] is True
    assert snapshot["sessions_total"] == 4
    assert snapshot["sessions_movies"] == 3
    assert snapshot["sessions_live_tv"] == 1
    assert snapshot["sessions_invalid"] == 1
    assert snapshot["sessions_tiny"] == 1
    assert snapshot["plugin_status"] == "available"
    assert snapshot["last_source"] == "playback_reporting"
    assert snapshot["task"]["status"] == "success"
    assert snapshot["impressions_total"] == 0


def test_run_pauses_when_jellyfin_users_cannot_be_read(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.jf.user_error = ExternalServiceError("Jellyfin request failed: connection refused")
    result = harness.run(datetime(2026, 12, 31, 12, 0, 0))
    assert result["status"] == "paused"
    assert harness.rows(PlaybackSession) == []
    tasks = harness.rows(TaskRun, engine="viewing_record")
    assert tasks and tasks[-1].status == "paused"


def test_jellyfin_client_helpers_call_the_plugin_and_sessions_api() -> None:
    calls: list[tuple[str, str, dict]] = []

    async def fake_request(self, method, path, *, params=None, json_body=None, headers=None, timeout=None):
        calls.append((method, path, {"params": params, "json": json_body}))
        if path == "/user_usage_stats/submit_custom_query":
            return {"colums": ["RowId"], "results": [["1"]], "message": ""}
        if path == "/Sessions":
            return [{"Id": "s1", "NowPlayingItem": {"Id": "i1"}}]
        if path == "/Items":
            return {"Items": [{"Id": "i1", "RunTimeTicks": 72000000000}]}
        raise AssertionError(path)

    client = JellyfinClient(
        Settings(jellyfin_base_url="http://jellyfin.test", jellyfin_api_key="test-key")
    )
    JellyfinClient._request = fake_request  # type: ignore[method-assign]
    try:
        payload = asyncio.run(client.playback_reporting_query("SELECT rowid FROM PlaybackActivity"))
        assert payload["results"] == [["1"]]
        assert calls[-1] == (
            "POST",
            "/user_usage_stats/submit_custom_query",
            {"params": None, "json": {"CustomQueryString": "SELECT rowid FROM PlaybackActivity", "ReplaceUserId": False}},
        )

        sessions = asyncio.run(client.get_active_sessions())
        assert sessions[0]["Id"] == "s1"
        assert calls[-1][:2] == ("GET", "/Sessions")

        items = asyncio.run(client.get_items_by_ids(["a", "b"]))
        assert items[0]["Id"] == "i1"
        assert calls[-1] == ("GET", "/Items", {"params": {"ids": "a,b"}, "json": None})
    finally:
        del JellyfinClient._request

    unconfigured = JellyfinClient(Settings())
    try:
        asyncio.run(unconfigured.get_active_sessions())
    except (ClientConfigError, ExternalServiceError):
        pass
    else:  # pragma: no cover - a misconfigured client must refuse
        raise AssertionError("unconfigured Jellyfin client should refuse to read sessions")
