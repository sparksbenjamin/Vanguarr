import asyncio
import json
from datetime import datetime, timedelta
from types import SimpleNamespace

from fastapi.testclient import TestClient
from sqlalchemy import create_engine, inspect, select
from sqlalchemy.orm import sessionmaker

from app.api.seer import SeerRequestResult
from app.core import heart_requests
from app.core.db import Base
from app.core.models import DecisionLog, HeartRequest, LibraryMedia, RequestedMedia
from app.core.services import VanguarrService
from app.core.settings import Settings


USER_ID = "66456a3a-4cd3-46e3-83ce-254e99d4b09a"
# Live shapes from the Jellyfin 12.3 read-only check: a Gelato stub is LocationType Remote with a
# gelato:// path and a ParentId that is not the library's ItemId; a local movie is FileSystem under
# /data/media/movies.
GELATO_PATH = "gelato://stub/tt0416449"
LOCAL_PATH = "/data/media/movies/The Matrix (1999)/The Matrix.mkv"


class FakeSeer:
    def __init__(self) -> None:
        self.calls: list[dict[str, object]] = []
        self.result = SeerRequestResult(created=True, request_id=501, status_code=201, message="")
        self.error: Exception | None = None

    async def request_media(
        self,
        media_type: str,
        media_id: int,
        *,
        tvdb_id: int | None = None,
        seasons: list[int] | str | None = None,
        seer_user_id: int | None = None,
    ) -> SeerRequestResult:
        self.calls.append(
            {
                "media_type": media_type,
                "media_id": media_id,
                "tvdb_id": tvdb_id,
                "seasons": seasons,
                "seer_user_id": seer_user_id,
            }
        )
        if self.error is not None:
            raise self.error
        return self.result


class FakeMediaServer:
    def __init__(self, favorites: list[dict] | None = None) -> None:
        self.favorite_calls: list[str] = []
        self.folder_calls: list[int] = []
        self.favorites = list(favorites or [])
        self.folders = [
            {"Name": "Gelato", "ItemId": "lib-gelato", "Locations": ["/data/on-demand/gelato/netflix-movies"]},
            {"Name": "Movies", "ItemId": "lib-movies", "Locations": ["/data/media/movies"]},
        ]

    async def list_users(self) -> list[dict]:
        return [{"Id": USER_ID, "Name": "alice"}]

    async def get_library_folders(self) -> list[dict]:
        self.folder_calls.append(1)
        return list(self.folders)

    async def get_favorite_items(self, user_id: str) -> list[dict]:
        self.favorite_calls.append(user_id)
        return list(self.favorites)


def movie(
    item_id: str = "jf-matrix",
    *,
    tmdb: str = "603",
    title: str = "The Matrix",
    path: str = GELATO_PATH,
    year: int = 1999,
    location_type: str = "Remote",
) -> dict:
    return {
        "Id": item_id,
        "Name": title,
        "Type": "Movie",
        "Path": path,
        "LocationType": location_type,
        "ParentId": "not-the-library-item-id",
        "ProviderIds": {"Tmdb": tmdb},
        "ProductionYear": year,
    }


def local_movie(item_id: str = "jf-local", *, tmdb: str = "603", title: str = "The Matrix") -> dict:
    return movie(item_id, tmdb=tmdb, title=title, path=LOCAL_PATH, location_type="FileSystem")


def series(item_id: str = "jf-series", *, tmdb: str = "1399", title: str = "Game of Thrones") -> dict:
    return {
        "Id": item_id,
        "Name": title,
        "Type": "Series",
        "Path": "gelato://stub/tt0944947",
        "LocationType": "Remote",
        "ParentId": "not-the-library-item-id",
        "ProviderIds": {"Tmdb": tmdb},
        "ProductionYear": 2011,
    }


class Harness:
    def __init__(
        self,
        tmp_path,
        *,
        favorites: list[dict] | None = None,
        on_demand_libraries: str = "",
    ) -> None:
        self.tmp_path = tmp_path
        self.settings = Settings(
            data_dir=tmp_path / "data",
            profiles_dir=tmp_path / "profiles",
            logs_dir=tmp_path / "logs",
            log_file=tmp_path / "logs" / "vanguarr.log",
            on_demand_libraries=on_demand_libraries,
        )
        self.engine = create_engine(
            f"sqlite:///{tmp_path / 'vanguarr.db'}",
            connect_args={"check_same_thread": False},
        )
        Base.metadata.create_all(bind=self.engine)
        self.session_factory = sessionmaker(
            bind=self.engine, autoflush=False, autocommit=False, expire_on_commit=False
        )
        self.media = FakeMediaServer(favorites)
        self.seer = FakeSeer()
        self.service = self.new_service()

    def new_service(self) -> VanguarrService:
        service = VanguarrService(
            settings=self.settings,
            media_server=self.media,
            seer=self.seer,
            tmdb=SimpleNamespace(enabled=False),
            llm=SimpleNamespace(),
            session_factory=self.session_factory,
        )
        service._jellyfin_client = lambda: self.media  # type: ignore[method-assign]
        return service

    def enable(self, *, mode: str = "first_season", seer_user_id=None, weekly_limit=None) -> dict:
        return asyncio.run(
            self.service.update_profile_heart_requests(
                username="alice",
                mode=mode,
                seer_user_id=seer_user_id,
                weekly_limit=weekly_limit,
                source="test",
            )
        )

    def poll(self, now: datetime, service: VanguarrService | None = None) -> dict:
        target = service or self.service
        return asyncio.run(target.run_heart_requests(trigger_source="test", now=now))

    def rows(self, model, **filters) -> list:
        with self.session_factory() as session:
            stmt = select(model)
            for key, value in filters.items():
                stmt = stmt.where(getattr(model, key) == value)
            return list(session.scalars(stmt))

    def heart_logs(self) -> list:
        return [row for row in self.rows(DecisionLog) if row.decision != "SETTINGS"]


def test_baseline_then_new_heart_is_requested_after_the_wait(tmp_path) -> None:
    harness = Harness(tmp_path, favorites=[movie("jf-old", tmdb="111", title="Old Heart")])
    t0 = datetime(2026, 12, 30, 12, 0, 0)

    harness.enable(mode="first_season")

    profile = harness.service.profile_store.read_payload("alice")
    assert profile["heart_requests"]["baseline_item_ids"] == ["jf-old"]
    assert profile["heart_requests"]["baseline_at"]
    assert harness.seer.calls == []
    assert harness.rows(HeartRequest) == []

    harness.media.favorites.append(movie("jf-new", tmdb="603", title="The Matrix"))
    first = harness.poll(t0)
    assert first["queued"] == 1
    assert harness.seer.calls == []
    queued = harness.rows(HeartRequest)
    assert len(queued) == 1
    assert queued[0].state == "pending"
    assert queued[0].due_at == t0 + timedelta(minutes=10)

    # Still inside the wait: nothing is sent.
    harness.poll(t0 + timedelta(minutes=9))
    assert harness.seer.calls == []

    second = harness.poll(t0 + timedelta(minutes=11))
    assert second["requested"] == 1
    assert harness.seer.calls == [
        {
            "media_type": "movie",
            "media_id": 603,
            "tvdb_id": None,
            "seasons": None,
            "seer_user_id": None,
        }
    ]
    submitted = harness.rows(HeartRequest)[0]
    assert submitted.state == "submitted"
    assert submitted.seer_request_id == 501
    requested = harness.rows(RequestedMedia)
    assert [(row.username, row.media_type, row.media_id, row.source) for row in requested] == [
        ("alice", "movie", 603, "heart")
    ]
    logs = harness.heart_logs()
    assert [(row.engine, row.source, row.decision, row.requested) for row in logs] == [
        ("heart_requests", "heart", "REQUEST", True)
    ]


def test_heart_removed_during_the_wait_cancels_without_request(tmp_path) -> None:
    harness = Harness(tmp_path)
    t0 = datetime(2026, 12, 30, 12, 0, 0)
    harness.enable(mode="first_season")

    harness.media.favorites.append(movie())
    assert harness.poll(t0)["queued"] == 1

    harness.media.favorites.clear()
    result = harness.poll(t0 + timedelta(minutes=11))

    assert result["cancelled"] == 1
    assert harness.seer.calls == []
    assert harness.rows(HeartRequest) == []
    logs = harness.heart_logs()
    assert [(row.decision, row.source, row.requested) for row in logs] == [("CANCELLED", "heart", False)]

    # A later re-heart waits again and is then requested once.
    harness.media.favorites.append(movie())
    assert harness.poll(t0 + timedelta(minutes=12))["queued"] == 1
    assert harness.poll(t0 + timedelta(minutes=23))["requested"] == 1
    assert len(harness.seer.calls) == 1


def test_local_copy_skips_the_heart_request(tmp_path) -> None:
    harness = Harness(tmp_path)
    t0 = datetime(2026, 12, 30, 12, 0, 0)
    harness.enable(mode="first_season")
    with harness.session_factory() as session:
        session.add(
            LibraryMedia(
                source_provider="jellyfin",
                media_server_id="jf-local",
                media_type="movie",
                title="The Matrix",
                tmdb_id=603,
                production_year=1999,
                state="available",
                on_demand=False,
            )
        )
        session.commit()

    harness.media.favorites.append(movie())
    harness.poll(t0)
    result = harness.poll(t0 + timedelta(minutes=11))

    assert result["skipped"] == 1
    assert harness.seer.calls == []
    row = harness.rows(HeartRequest)[0]
    assert row.state == "skipped"
    log = harness.heart_logs()[0]
    assert (log.decision, log.source) == ("SKIP", "heart")
    assert "local copy" in log.reasoning


def test_on_demand_library_row_does_not_count_as_a_local_copy(tmp_path) -> None:
    harness = Harness(tmp_path)
    t0 = datetime(2026, 12, 30, 12, 0, 0)
    harness.enable(mode="first_season")
    with harness.session_factory() as session:
        session.add(
            LibraryMedia(
                source_provider="jellyfin",
                media_server_id="jf-matrix",
                media_type="movie",
                title="The Matrix",
                tmdb_id=603,
                production_year=1999,
                state="available",
                on_demand=True,
            )
        )
        session.commit()

    harness.media.favorites.append(movie())
    harness.poll(t0)
    result = harness.poll(t0 + timedelta(minutes=11))

    assert result["requested"] == 1
    assert len(harness.seer.calls) == 1


def test_already_requested_title_is_skipped(tmp_path) -> None:
    harness = Harness(tmp_path)
    t0 = datetime(2026, 12, 30, 12, 0, 0)
    harness.enable(mode="first_season")
    with harness.session_factory() as session:
        session.add(
            RequestedMedia(
                username="alice",
                media_type="movie",
                media_id=603,
                media_title="The Matrix",
                source="recommended:seed",
                seer_request_id=77,
            )
        )
        session.commit()

    harness.media.favorites.append(movie())
    harness.poll(t0)
    result = harness.poll(t0 + timedelta(minutes=11))

    assert result["skipped"] == 1
    assert harness.seer.calls == []
    assert harness.heart_logs()[0].decision == "SKIP"
    assert "already" in harness.heart_logs()[0].reasoning


def test_weekly_limit_skips_further_heart_requests(tmp_path) -> None:
    harness = Harness(tmp_path)
    now = datetime(2026, 12, 30, 12, 0, 0)
    harness.enable(mode="first_season", weekly_limit=1)
    with harness.session_factory() as session:
        session.add(
            HeartRequest(
                username="alice",
                jellyfin_item_id="jf-earlier",
                media_type="movie",
                title_key="movie:tmdb:999",
                title="Earlier Heart",
                state="submitted",
                due_at=now - timedelta(days=2),
                submitted_at=now - timedelta(days=2),
            )
        )
        session.commit()

    harness.media.favorites.append(movie())
    harness.poll(now)
    result = harness.poll(now + timedelta(minutes=11))

    assert result["skipped"] == 1
    assert harness.seer.calls == []
    log = harness.heart_logs()[0]
    assert log.decision == "SKIP"
    assert "weekly limit" in log.reasoning


def test_restart_does_not_submit_the_same_title_twice(tmp_path) -> None:
    harness = Harness(tmp_path)
    t0 = datetime(2026, 12, 30, 12, 0, 0)
    harness.enable(mode="first_season")
    harness.media.favorites.append(movie())
    harness.poll(t0)
    assert harness.poll(t0 + timedelta(minutes=11))["requested"] == 1

    # A fresh service on the same database and profile folder, as after a restart.
    restarted_seer = FakeSeer()
    harness.seer = restarted_seer
    restarted = harness.new_service()
    result = harness.poll(t0 + timedelta(minutes=25), service=restarted)

    assert restarted_seer.calls == []
    assert result["requested"] == 0
    assert result["queued"] == 0
    assert len(harness.rows(HeartRequest)) == 1
    assert harness.rows(HeartRequest)[0].state == "submitted"


def test_seer_failure_retries_three_times_then_gives_up_visibly(tmp_path) -> None:
    harness = Harness(tmp_path)
    t0 = datetime(2026, 12, 30, 12, 0, 0)
    harness.enable(mode="first_season")
    harness.seer.error = RuntimeError("Seer is down")
    harness.media.favorites.append(movie())

    harness.poll(t0)
    first = harness.poll(t0 + timedelta(minutes=11))
    assert first["failures"] == 0
    row = harness.rows(HeartRequest)[0]
    assert (row.state, row.attempts) == ("pending", 1)
    assert row.last_error == "Seer is down"
    assert row.due_at == t0 + timedelta(minutes=11) + timedelta(minutes=15)

    harness.poll(row.due_at + timedelta(minutes=1))
    row = harness.rows(HeartRequest)[0]
    assert (row.state, row.attempts) == ("pending", 2)

    final = harness.poll(row.due_at + timedelta(minutes=1))
    assert final["failures"] == 1
    row = harness.rows(HeartRequest)[0]
    assert (row.state, row.attempts) == ("failed", 3)
    assert len(harness.seer.calls) == 3
    logs = harness.heart_logs()
    decisions = [log.decision for log in logs]
    assert decisions == ["RETRY", "RETRY", "FAILED"]
    assert all(log.error == "Seer is down" for log in logs)
    assert all(log.source == "heart" for log in logs)


def test_profile_off_is_not_polled_and_requests_nothing(tmp_path) -> None:
    harness = Harness(tmp_path, favorites=[movie()])
    t0 = datetime(2026, 12, 30, 12, 0, 0)

    result = harness.poll(t0)

    assert result["profiles_checked"] == 0
    assert harness.media.favorite_calls == []
    assert harness.media.folder_calls == []
    assert harness.seer.calls == []
    assert harness.rows(HeartRequest) == []


def test_season_choice_and_per_profile_seer_user(tmp_path) -> None:
    harness = Harness(tmp_path)
    t0 = datetime(2026, 12, 30, 12, 0, 0)
    harness.enable(mode="first_season", seer_user_id=42)
    harness.media.favorites.append(series())

    harness.poll(t0)
    assert harness.poll(t0 + timedelta(minutes=11))["requested"] == 1
    assert harness.seer.calls[0]["media_type"] == "tv"
    assert harness.seer.calls[0]["seasons"] == [1]
    assert harness.seer.calls[0]["seer_user_id"] == 42

    # All seasons on a second profile-mode switch: a fresh baseline, then "all" is sent.
    asyncio.run(harness.service.update_profile_heart_requests(username="alice", mode="off", source="test"))
    harness.media.favorites.clear()
    asyncio.run(
        harness.service.update_profile_heart_requests(username="alice", mode="all_seasons", source="test")
    )
    with harness.session_factory() as session:
        for row in session.scalars(select(HeartRequest)):
            session.delete(row)
        session.commit()
    other_series = series("jf-series-2", tmdb="1396", title="Breaking Bad")
    harness.media.favorites.append(other_series)

    harness.poll(t0 + timedelta(minutes=30))
    assert harness.poll(t0 + timedelta(minutes=41))["requested"] == 1
    assert harness.seer.calls[1]["seasons"] == "all"
    assert harness.seer.calls[1]["media_id"] == 1396
    assert harness.seer.calls[1]["seer_user_id"] is None


def test_turning_off_and_on_again_takes_a_new_baseline(tmp_path) -> None:
    harness = Harness(tmp_path, favorites=[movie("jf-old", tmdb="111", title="Old Heart")])
    t0 = datetime(2026, 12, 30, 12, 0, 0)
    harness.enable(mode="first_season")

    harness.media.favorites.append(movie("jf-mid", tmdb="222", title="Mid Heart"))
    harness.poll(t0)
    assert harness.rows(HeartRequest)[0].state == "pending"

    asyncio.run(harness.service.update_profile_heart_requests(username="alice", mode="off", source="test"))
    off_payload = harness.service.profile_store.read_payload("alice")
    assert off_payload["heart_requests"]["baseline_item_ids"] == []

    asyncio.run(
        harness.service.update_profile_heart_requests(username="alice", mode="first_season", source="test")
    )
    on_payload = harness.service.profile_store.read_payload("alice")
    assert sorted(on_payload["heart_requests"]["baseline_item_ids"]) == ["jf-mid", "jf-old"]

    # The mid heart is now baseline, so it is not queued again.
    result = harness.poll(t0 + timedelta(minutes=12))
    assert result["queued"] == 0
    assert result["requested"] == 0
    assert harness.seer.calls == []


def test_manifest_page_shows_heart_controls_and_saves_settings(monkeypatch) -> None:
    from app.main import app

    with TestClient(app) as client:
        page = client.get("/manifest?username=alice")
        received: dict[str, object] = {}

        async def fake_update_profile_heart_requests(**kwargs):
            received.update(kwargs)
            return {"heart_requests": {"mode": "all_seasons"}, "baseline": {"error": None}}

        monkeypatch.setattr(
            client.app.state.vanguarr,
            "update_profile_heart_requests",
            fake_update_profile_heart_requests,
        )
        response = client.post(
            "/manifest/actions/heart-requests",
            data={
                "username": "alice",
                "heart_mode": "all_seasons",
                "heart_seer_user_id": "42",
                "heart_weekly_limit": "7",
                "review": "1",
            },
            follow_redirects=False,
        )

    assert page.status_code == 200
    assert "Heart to Seer" in page.text
    assert "/manifest/actions/heart-requests" in page.text
    assert response.status_code == 303
    assert "username=alice" in response.headers["location"]
    assert received == {
        "username": "alice",
        "mode": "all_seasons",
        "seer_user_id": "42",
        "weekly_limit": "7",
        "source": "manifest",
    }


def test_heart_settings_defaults_leave_upgrades_unchanged() -> None:
    settings = Settings()

    assert settings.on_demand_libraries == ""
    assert settings.heart_request_poll_cron == "*/5 * * * *"
    assert heart_requests.normalize_heart_settings(None) == {
        "mode": "off",
        "seer_user_id": None,
        "weekly_limit": 5,
        "baseline_at": None,
        "baseline_item_ids": [],
    }


def test_on_demand_marker_uses_location_type_and_the_optional_library_list() -> None:
    folders = [
        {
            "name": "Gelato",
            "item_id": "a1b2c3d4-0000-0000-0000-000000000001",
            "locations": ["/data/on-demand/gelato/netflix-movies"],
        },
        {"name": "Movies", "item_id": "a1b2c3d4-0000-0000-0000-000000000002", "locations": ["/data/media/movies"]},
    ]
    roots, library_ids = heart_requests.resolve_on_demand_targets(folders, ["gelato"])

    assert roots == ["/data/on-demand/gelato/netflix-movies"]

    # Live Gelato shape: Remote with a gelato:// path, ParentId not the library id. No setting needed.
    assert heart_requests.item_is_on_demand(movie(), roots=[], library_item_ids=set())
    # The numeric enum (Remote = 1) is accepted too.
    assert heart_requests.item_is_on_demand(
        {"Path": GELATO_PATH, "LocationType": 1}, roots=[], library_item_ids=set()
    )

    # A FileSystem movie outside the listed libraries stays local.
    assert not heart_requests.item_is_on_demand(local_movie(), roots=roots, library_item_ids=library_ids)
    assert not heart_requests.item_is_on_demand(
        movie(path=LOCAL_PATH, location_type="FileSystem"), roots=[], library_item_ids=set()
    )
    # An ordinary file inside a listed on-demand library root is on demand (optional extra).
    assert heart_requests.item_is_on_demand(
        {
            "Path": "/data/on-demand/gelato/netflix-movies/Big Buck Bunny.mkv",
            "LocationType": "FileSystem",
        },
        roots=roots,
        library_item_ids=library_ids,
    )
    assert not heart_requests.item_is_on_demand(
        {"Path": "/data/on-demand/gelato/netflix-movies-old/x.mkv", "LocationType": "FileSystem"},
        roots=roots,
        library_item_ids=library_ids,
    )
    # Channel, virtual, offline, unknown and pathless items are never on demand.
    assert not heart_requests.item_is_on_demand(movie(path="", location_type="Remote"), roots=roots, library_item_ids=library_ids)
    assert not heart_requests.item_is_on_demand(movie(location_type="Virtual"), roots=roots, library_item_ids=library_ids)
    assert not heart_requests.item_is_on_demand(movie(location_type="Offline"), roots=roots, library_item_ids=library_ids)
    channel_item = {
        "Path": "/data/on-demand/gelato/netflix-movies/live.mkv",
        "LocationType": "FileSystem",
        "SourceType": "Channel",
        "ChannelId": "chan-1",
    }
    assert not heart_requests.item_is_on_demand(channel_item, roots=roots, library_item_ids=library_ids)


def test_library_media_gains_on_demand_column_from_an_old_table(tmp_path, monkeypatch) -> None:
    from app.core import db

    engine = create_engine(f"sqlite:///{tmp_path / 'old.db'}", connect_args={"check_same_thread": False})
    with engine.begin() as connection:
        connection.exec_driver_sql(
            """
            CREATE TABLE library_media (
                id INTEGER PRIMARY KEY,
                source_provider VARCHAR(32) NOT NULL DEFAULT 'jellyfin',
                media_server_id VARCHAR(128) NOT NULL,
                media_type VARCHAR(32) NOT NULL DEFAULT '',
                title VARCHAR(255) NOT NULL DEFAULT '',
                sort_title VARCHAR(255) NOT NULL DEFAULT '',
                overview TEXT NOT NULL DEFAULT '',
                production_year INTEGER,
                release_date VARCHAR(64),
                community_rating FLOAT,
                genres_json TEXT NOT NULL DEFAULT '[]',
                state VARCHAR(32) NOT NULL DEFAULT 'available',
                tmdb_id INTEGER,
                tvdb_id INTEGER,
                imdb_id VARCHAR(32),
                content_fingerprint VARCHAR(64) NOT NULL DEFAULT '',
                last_seen_at DATETIME,
                payload_json TEXT NOT NULL DEFAULT '{}'
            )
            """
        )
        connection.exec_driver_sql(
            "INSERT INTO library_media (media_server_id, title) VALUES ('old-row', 'Old Movie')"
        )

    monkeypatch.setattr(db, "engine", engine)
    db._migrate_runtime_schema()

    columns = {column["name"] for column in inspect(engine).get_columns("library_media")}
    assert "on_demand" in columns
    with engine.begin() as connection:
        row = connection.exec_driver_sql("SELECT on_demand FROM library_media WHERE media_server_id = 'old-row'").first()
    assert row[0] == 0


def test_heart_request_queue_is_serialised_on_the_manifest_page(tmp_path) -> None:
    harness = Harness(tmp_path)
    t0 = datetime(2026, 12, 30, 12, 0, 0)
    harness.enable(mode="first_season")
    harness.media.favorites.append(movie())
    harness.poll(t0)

    recent = harness.service.get_recent_heart_requests("alice")
    assert [item["title"] for item in recent] == ["The Matrix"]
    assert recent[0]["state"] == "pending"
    assert json.loads(harness.rows(HeartRequest)[0].external_ids_json) == {"tmdb": "603"}


def test_favorites_failure_skips_the_profile_without_cancelling_pending_requests(tmp_path) -> None:
    harness = Harness(tmp_path)
    t0 = datetime(2026, 12, 30, 12, 0, 0)
    harness.enable(mode="first_season")
    harness.media.favorites.append(movie())
    assert harness.poll(t0)["queued"] == 1

    async def failing_favorites(user_id: str) -> list[dict]:
        raise RuntimeError("Jellyfin is down")

    harness.media.get_favorite_items = failing_favorites  # type: ignore[method-assign]
    result = harness.poll(t0 + timedelta(minutes=11))

    assert harness.seer.calls == []
    assert result["cancelled"] == 0
    assert result["errors"]
    row = harness.rows(HeartRequest)[0]
    assert row.state == "pending"
    assert harness.heart_logs() == []


def test_remote_gelato_heart_is_queued_then_sent_once_without_any_setting(tmp_path) -> None:
    # A fresh install with On-Demand Libraries blank: the live Gelato shape alone must be enough.
    harness = Harness(tmp_path, on_demand_libraries="")
    t0 = datetime(2026, 12, 30, 12, 0, 0)
    harness.enable(mode="first_season")
    harness.media.favorites.append(movie())

    assert harness.poll(t0)["queued"] == 1
    result = harness.poll(t0 + timedelta(minutes=11))

    assert result["requested"] == 1
    assert harness.seer.calls == [
        {
            "media_type": "movie",
            "media_id": 603,
            "tvdb_id": None,
            "seasons": None,
            "seer_user_id": None,
        }
    ]
    assert harness.rows(HeartRequest)[0].state == "submitted"
    log = harness.heart_logs()[0]
    assert (log.engine, log.source, log.decision, log.requested) == ("heart_requests", "heart", "REQUEST", True)
    # A blank On-Demand Libraries list means the poll makes no Jellyfin library request either.
    assert harness.media.folder_calls == []


def test_remote_gelato_title_with_a_filesystem_copy_is_skipped(tmp_path) -> None:
    harness = Harness(tmp_path, on_demand_libraries="")
    t0 = datetime(2026, 12, 30, 12, 0, 0)
    harness.enable(mode="first_season")
    with harness.session_factory() as session:
        session.add(
            LibraryMedia(
                source_provider="jellyfin",
                media_server_id="jf-local-603",
                media_type="movie",
                title="The Matrix",
                tmdb_id=603,
                production_year=1999,
                state="available",
                on_demand=False,
                payload_json=json.dumps(local_movie()),
            )
        )
        session.commit()

    harness.media.favorites.append(movie())
    harness.poll(t0)
    result = harness.poll(t0 + timedelta(minutes=11))

    assert result["skipped"] == 1
    assert harness.seer.calls == []
    assert harness.rows(HeartRequest)[0].state == "skipped"
    log = harness.heart_logs()[0]
    assert (log.decision, log.source) == ("SKIP", "heart")
    assert "local copy" in log.reasoning


def test_preupgrade_gelato_row_does_not_block_its_own_heart_request(tmp_path) -> None:
    # Before the next Library Sync an indexed Gelato row still has on_demand = False; its stored
    # Jellyfin payload carries LocationType Remote, so it must not be mistaken for a local copy.
    harness = Harness(tmp_path, on_demand_libraries="")
    t0 = datetime(2026, 12, 30, 12, 0, 0)
    harness.enable(mode="first_season")
    with harness.session_factory() as session:
        session.add(
            LibraryMedia(
                source_provider="jellyfin",
                media_server_id="jf-matrix",
                media_type="movie",
                title="The Matrix",
                tmdb_id=603,
                production_year=1999,
                state="available",
                on_demand=False,
                payload_json=json.dumps(movie()),
            )
        )
        session.commit()

    harness.media.favorites.append(movie())
    harness.poll(t0)
    result = harness.poll(t0 + timedelta(minutes=11))

    assert result["requested"] == 1
    assert result["skipped"] == 0
    assert len(harness.seer.calls) == 1


def test_optional_on_demand_library_list_marks_ordinary_files_on_demand(tmp_path) -> None:
    harness = Harness(tmp_path, on_demand_libraries="Gelato")
    t0 = datetime(2026, 12, 30, 12, 0, 0)
    harness.enable(mode="first_season")

    file_item = movie(
        "jf-file",
        tmdb="701",
        title="Big Buck Bunny",
        path="/data/on-demand/gelato/netflix-movies/Big Buck Bunny.mkv",
        location_type="FileSystem",
    )
    local_item = local_movie("jf-local-701", tmdb="701", title="Big Buck Bunny")
    harness.media.favorites.extend([file_item, local_item])

    first = harness.poll(t0)
    assert harness.media.folder_calls, "the optional library list needs the library folders"
    result = harness.poll(t0 + timedelta(minutes=11))

    # The listed-library FileSystem item is on demand; the FileSystem item in the normal library is not.
    assert first["queued"] == 1
    assert result["requested"] == 1
    assert [call["media_id"] for call in harness.seer.calls] == [701]


def test_library_sync_marks_remote_rows_on_demand(tmp_path) -> None:
    engine = create_engine(f"sqlite:///{tmp_path / 'sync.db'}", connect_args={"check_same_thread": False})
    session_factory = sessionmaker(bind=engine, autoflush=False, autocommit=False, expire_on_commit=False)
    Base.metadata.create_all(bind=engine)

    class FakeJellyfin:
        async def get_library_folders(self):
            return [
                {
                    "Name": "Gelato",
                    "ItemId": "lib-gelato",
                    "Locations": ["/data/on-demand/gelato/netflix-movies"],
                },
                {"Name": "Movies", "ItemId": "lib-movies", "Locations": ["/data/media/movies"]},
            ]

        async def get_library_items(self, parent_id=None):
            if parent_id == "lib-gelato":
                return [movie("gelato-1", tmdb="603", title="The Matrix")]
            if parent_id == "lib-movies":
                return [local_movie("local-1", tmdb="604", title="The Matrix Reloaded")]
            return []

    settings = Settings(
        data_dir=tmp_path / "data",
        profiles_dir=tmp_path / "profiles",
        logs_dir=tmp_path / "logs",
        log_file=tmp_path / "logs" / "vanguarr.log",
        suggestions_enabled=False,
    )

    class FakeMediaServer:
        async def list_users(self):
            return []

    service = VanguarrService(
        settings=settings,
        media_server=FakeMediaServer(),
        seer=SimpleNamespace(),
        tmdb=SimpleNamespace(enabled=False),
        llm=SimpleNamespace(),
        session_factory=session_factory,
    )
    fake_client = FakeJellyfin()
    service._jellyfin_client = lambda: fake_client  # type: ignore[method-assign]

    result = asyncio.run(service.run_library_sync())

    assert result["status"] == "success"
    with session_factory() as session:
        rows = {row.media_server_id: row for row in session.scalars(select(LibraryMedia))}
    assert rows["gelato-1"].on_demand is True
    assert rows["local-1"].on_demand is False
