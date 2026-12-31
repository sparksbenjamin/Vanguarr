from __future__ import annotations

import asyncio
import json
import re
import shutil
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, inspect, select, text
from sqlalchemy.orm import sessionmaker

from app.core import db as db_module
from app.core.background_runner import BackgroundEngineRunner
from app.core.config_store import SettingsManager
from app.core.db import Base
from app.core.models import (
    AppSetting,
    LibraryFact,
    ListImpression,
    PlaybackSession,
    StremioCatalogItem,
    SuggestedMedia,
)
from app.core.scheduler import EngineScheduler
from app.core.services import VanguarrService
from app.core.settings import Settings

ALICE_ID = "66456a3a-4cd3-46e3-83ce-254e99d4b09a"
BOB_ID = "11111111-2222-3333-4444-555566667777"
MATRIX_ID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
HEAT_ID = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
ARRIVAL_ID = "cccccccc-cccc-cccc-cccc-cccccccccccc"
SHOW_ID = "dddddddd-dddd-dddd-dddd-dddddddddddd"
LEGACY_TIMESTAMP = "2026-01-01 00:00:00.000000"

NEW_TABLES_BY_RELEASE = {
    "0.2.2": [
        "heart_requests",
        "library_facts",
        "list_impressions",
        "playback_sessions",
        "request_outcome_events",
        "requested_media_supporters",
        "stremio_catalog_items",
        "viewing_record_state",
    ],
    "main": [
        "library_facts",
        "list_impressions",
        "playback_sessions",
        "viewing_record_state",
    ],
}


def _payload(name: str, media_type: str = "Movie", **extra) -> str:
    data = {
        "Id": name.lower().replace(" ", "-"),
        "Name": name,
        "Type": media_type,
        "Overview": f"{name} overview.",
        "Genres": ["Drama"],
        "ProductionYear": 1999,
    }
    data.update(extra)
    # Deliberately missing DateCreated/Path: that is the live 0.2.2 stored-payload shape
    # fixed by the V-041 library sync repair.
    return json.dumps(data, ensure_ascii=True)


def _create_legacy_database(path: Path, release: str, profiles_dir: Path) -> None:
    engine = create_engine(f"sqlite:///{path}", connect_args={"check_same_thread": False})
    Base.metadata.create_all(bind=engine)
    with engine.begin() as connection:
        for table in NEW_TABLES_BY_RELEASE[release]:
            connection.exec_driver_sql(f'DROP TABLE IF EXISTS "{table}"')
        if release == "0.2.2":
            connection.exec_driver_sql("DROP INDEX IF EXISTS ix_library_media_on_demand")
            connection.exec_driver_sql("ALTER TABLE library_media DROP COLUMN on_demand")

        library_rows = [
            (1, MATRIX_ID, "movie", "The Matrix", 603, "tt0133093", ["Action", "Sci-Fi"]),
            (2, HEAT_ID, "movie", "Heat", 949, "tt0113277", ["Crime"]),
            (3, ARRIVAL_ID, "movie", "Arrival", 100, "tt2543164", ["Sci-Fi"]),
            (4, SHOW_ID, "tv", "Breaking Bad", 1396, None, ["Crime"]),
        ]
        for row_id, item_id, media_type, title, tmdb_id, imdb_id, genres in library_rows:
            payload = _payload(
                title,
                "Series" if media_type == "tv" else "Movie",
                Id=item_id,
                Genres=genres,
            )
            columns = [
                "id", "created_at", "updated_at", "source_provider", "media_server_id",
                "media_type", "title", "sort_title", "overview", "production_year",
                "release_date", "community_rating", "genres_json", "state", "tmdb_id",
                "tvdb_id", "imdb_id", "content_fingerprint", "last_seen_at", "payload_json",
            ]
            values = [
                row_id, LEGACY_TIMESTAMP, LEGACY_TIMESTAMP, "jellyfin", item_id,
                media_type, title, title.casefold(), f"{title} overview.", 1999,
                "1999-01-01", 7.8, json.dumps(genres), "available", tmdb_id,
                None, imdb_id, f"legacy-fingerprint-{row_id}", LEGACY_TIMESTAMP, payload,
            ]
            if release == "main":
                columns.append("on_demand")
                values.append(0)
            placeholders = ", ".join(f":p{index}" for index in range(len(values)))
            connection.execute(
                text(
                    "INSERT INTO library_media ("
                    + ", ".join(columns)
                    + ") VALUES ("
                    + placeholders
                    + ")"
                ),
                {f"p{index}": value for index, value in enumerate(values)},
            )

        for row_id, (username, user_id, title, media_type, tmdb_id, rank) in enumerate(
            (
                ("alice", ALICE_ID, "Legacy Movie Pick", "movie", 603, 1),
                ("bob", BOB_ID, "Legacy Show Pick", "tv", 1396, 1),
            ),
            start=1,
        ):
            connection.execute(
                text(
                    "INSERT INTO suggested_media (id, created_at, updated_at, jellyfin_user_id, "
                    "username, rank, media_type, title, overview, production_year, score, reasoning, "
                    "state, tmdb_id, tvdb_id, imdb_id, payload_json) VALUES "
                    "(:id, :created, :updated, :user_id, :username, :rank, :media_type, :title, :overview, "
                    ":year, :score, :reasoning, 'available', :tmdb, NULL, NULL, :payload)"
                ),
                {
                    "id": row_id,
                    "created": LEGACY_TIMESTAMP,
                    "updated": LEGACY_TIMESTAMP,
                    "user_id": user_id,
                    "username": username,
                    "rank": rank,
                    "media_type": media_type,
                    "title": title,
                    "overview": "Kept across the upgrade.",
                    "year": 2024,
                    "score": 0.91,
                    "reasoning": "legacy suggestion",
                    "tmdb": tmdb_id,
                    "payload": "{}",
                },
            )

        connection.execute(
            text(
                "INSERT INTO app_settings (key, value, updated_at) VALUES "
                "('suggestions_limit', '7', :ts), ('timezone', 'America/New_York', :ts)"
            ),
            {"ts": LEGACY_TIMESTAMP},
        )
        connection.execute(
            text(
                "INSERT INTO task_runs (id, engine, status, started_at, finished_at, summary, "
                "progress_current, progress_total, current_label, detail_json) VALUES "
                "(1, 'profile_architect', 'success', :ts, :ts, 'Legacy run', 1, 1, '', '{}')"
            ),
            {"ts": LEGACY_TIMESTAMP},
        )
        connection.execute(
            text(
                "INSERT INTO decision_logs (id, created_at, engine, username, media_type, media_id, "
                "media_title, source, decision, confidence, threshold, requested, request_id, "
                "reasoning, payload_json, error) VALUES "
                "(1, :ts, 'decision_engine', 'alice', 'movie', 603, 'The Matrix', 'library', "
                "'SKIP', 0.5, 0.72, 0, NULL, 'legacy decision', '{}', NULL)"
            ),
            {"ts": LEGACY_TIMESTAMP},
        )
        connection.execute(
            text(
                "INSERT INTO requested_media (id, created_at, username, media_type, media_id, "
                "media_title, source, seer_request_id) VALUES "
                "(1, :ts, 'alice', 'movie', 603, 'The Matrix', 'legacy', 42)"
            ),
            {"ts": LEGACY_TIMESTAMP},
        )

        if release == "main":
            connection.execute(
                text(
                    "INSERT INTO stremio_catalog_items (id, created_at, updated_at, username, rank, "
                    "stremio_type, media_type, imdb_id, tmdb_id, title, overview, year, rating, "
                    "confidence, poster_url, genres, sources, payload_json) VALUES "
                    "(1, :ts, :ts, 'alice', 1, 'movie', 'movie', 'tt0133093', 603, 'The Matrix', "
                    "'Legacy stream row', 1999, 8.7, 0.9, '', 'Action', 'legacy', '{}')"
                ),
                {"ts": LEGACY_TIMESTAMP},
            )
            connection.execute(
                text(
                    "INSERT INTO heart_requests (id, created_at, updated_at, username, "
                    "jellyfin_item_id, media_type, title_key, title, external_ids_json, state, "
                    "due_at, attempts, payload_json) VALUES "
                    "(1, :ts, :ts, 'alice', 'item-heart', 'movie', 'movie:949', 'Heat', '{}', "
                    "'pending', :ts, 0, '{}')"
                ),
                {"ts": LEGACY_TIMESTAMP},
            )
            connection.execute(
                text(
                    "INSERT INTO requested_media_supporters (id, created_at, requested_media_id, "
                    "username, source) VALUES (1, :ts, 1, 'alice', 'legacy')"
                ),
                {"ts": LEGACY_TIMESTAMP},
            )
            connection.execute(
                text(
                    "INSERT INTO request_outcome_events (id, created_at, requested_media_id, "
                    "username, media_type, media_id, media_title, request_id, outcome, source, "
                    "detail, payload_json) VALUES "
                    "(1, :ts, 1, 'alice', 'movie', 603, 'The Matrix', 42, 'available', 'legacy', "
                    "'kept', '{}')"
                ),
                {"ts": LEGACY_TIMESTAMP},
            )

    engine.dispose()
    profiles_dir.mkdir(parents=True, exist_ok=True)
    for username, title in (("alice", "The Matrix"), ("bob", "Breaking Bad")):
        (profiles_dir / f"{username}.json").write_text(
            json.dumps(
                {
                    "profile_version": "v5",
                    "profile_state": "ready",
                    "username": username,
                    "history_count": 3,
                    "top_titles": [{"title": title, "score": 1.0}],
                    "summary_block": f"Legacy profile for {username}.",
                },
                indent=2,
            ),
            encoding="utf-8",
        )
    (profiles_dir / "alice.txt").write_text("Legacy summary for alice.\n", encoding="utf-8")


class FakeJellyfin:
    COLUMNS = [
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

    def __init__(self) -> None:
        self.users = [
            {"Id": ALICE_ID, "Name": "alice", "Policy": {}},
            {"Id": BOB_ID, "Name": "bob", "Policy": {}},
        ]
        self.history = {ALICE_ID: [], BOB_ID: []}
        self.user_items = {
            ALICE_ID: [MATRIX_ID, HEAT_ID, ARRIVAL_ID, SHOW_ID],
            BOB_ID: [MATRIX_ID, HEAT_ID, ARRIVAL_ID, SHOW_ID],
        }
        self.items = {
            MATRIX_ID: {
                "Id": MATRIX_ID,
                "Type": "Movie",
                "Name": "The Matrix",
                "RunTimeTicks": 7200 * 10_000_000,
            },
            HEAT_ID: {
                "Id": HEAT_ID,
                "Type": "Movie",
                "Name": "Heat",
                "RunTimeTicks": 7200 * 10_000_000,
            },
            ARRIVAL_ID: {
                "Id": ARRIVAL_ID,
                "Type": "Movie",
                "Name": "Arrival",
                "RunTimeTicks": 7200 * 10_000_000,
            },
            SHOW_ID: {
                "Id": SHOW_ID,
                "Type": "Series",
                "Name": "Breaking Bad",
            },
        }
        self.plugin_rows = [
            {
                "rowid": 1,
                "datecreated": "2026-12-30 20:00:00",
                "userid": ALICE_ID.replace("-", ""),
                "itemid": MATRIX_ID.replace("-", ""),
                "itemtype": "Movie",
                "itemname": "The Matrix",
                "playbackmethod": "DirectPlay",
                "clientname": "Jellyfin Web",
                "devicename": "Living Room TV",
                "playduration": 7200,
            },
            {
                "rowid": 2,
                "datecreated": "2026-12-29 20:00:00",
                "userid": BOB_ID.replace("-", ""),
                "itemid": HEAT_ID.replace("-", ""),
                "itemtype": "Movie",
                "itemname": "Heat",
                "playbackmethod": "DirectPlay",
                "clientname": "Jellyfin Web",
                "devicename": "Bedroom TV",
                "playduration": 7200,
            },
        ]

    async def list_users(self):
        return list(self.users)

    async def playback_reporting_query(self, query: str) -> dict:
        cursor = int(re.search(r"rowid > (\d+)", query).group(1))
        limit = int(re.search(r"LIMIT (\d+)", query).group(1))
        rows = [row for row in self.plugin_rows if int(row["rowid"]) > cursor][:limit]
        if not rows:
            return {"colums": [], "results": [], "message": "Query executed, no data returned."}
        key_by_column = {
            "RowId": "rowid",
            "DateCreated": "datecreated",
            "UserId": "userid",
            "ItemId": "itemid",
            "ItemType": "itemtype",
            "ItemName": "itemname",
            "PlaybackMethod": "playbackmethod",
            "ClientName": "clientname",
            "DeviceName": "devicename",
            "PlayDuration": "playduration",
        }
        results = [
            [str(row[key_by_column[column]]) for column in self.COLUMNS]
            for row in rows
        ]
        return {"colums": list(self.COLUMNS), "results": results, "message": ""}

    async def get_active_sessions(self):
        return []

    async def get_items_by_ids(self, ids):
        return [self.items[item_id] for item_id in ids if item_id in self.items]

    async def get_played_history_full(self, user_id: str):
        return list(self.history.get(user_id, []))

    async def get_user_library_item_ids(self, user_id: str):
        return list(self.user_items.get(user_id, []))

    async def get_favorite_items(self, user_id: str, limit=None):
        return []

    async def get_library_folders(self):
        return []


class FakeTMDb:
    enabled = True

    def __init__(self) -> None:
        self.calls: list[tuple[str, int]] = []

    async def get_facts_payload(self, media_type: str, tmdb_id: int) -> dict:
        self.calls.append((media_type, tmdb_id))
        return {
            "id": tmdb_id,
            "title" if media_type == "movie" else "name": f"Title {tmdb_id}",
            "genres": [{"name": "Drama"}],
            "keywords": {"keywords": [{"name": "legacy"}]},
            "credits": {"cast": [{"name": "Legacy Actor"}], "crew": []},
            "aggregate_credits": {"cast": [{"name": "Legacy Actor"}], "crew": []},
            "created_by": [{"name": "Legacy Creator"}],
            "recommendations": {"results": []},
            "vote_count": 123,
            "vote_average": 7.5,
            "overview": f"Overview for {tmdb_id}.",
        }


def _upgrade_case(tmp_path: Path, monkeypatch, release: str) -> None:
    legacy_db = tmp_path / f"legacy-{release}.db"
    legacy_profiles = tmp_path / f"legacy-profiles-{release}"
    _create_legacy_database(legacy_db, release, legacy_profiles)

    source_engine = create_engine(f"sqlite:///{legacy_db}", connect_args={"check_same_thread": False})
    with source_engine.connect() as connection:
        source_tables = {
            row[0]
            for row in connection.execute(text("SELECT name FROM sqlite_master WHERE type='table'"))
        }
    source_engine.dispose()
    assert "playback_sessions" not in source_tables
    assert "list_impressions" not in source_tables

    data_dir = tmp_path / f"upgraded-{release}" / "data"
    profiles_dir = tmp_path / f"upgraded-{release}" / "profiles"
    data_dir.mkdir(parents=True)
    shutil.copy2(legacy_db, data_dir / "vanguarr.db")
    shutil.copytree(legacy_profiles, profiles_dir)
    upgrade_db = data_dir / "vanguarr.db"

    upgrade_engine = create_engine(
        f"sqlite:///{upgrade_db}", connect_args={"check_same_thread": False}
    )
    monkeypatch.setattr(db_module, "engine", upgrade_engine)
    db_module.init_db()
    db_module._migrate_runtime_schema()

    # The source database is only a template; the upgraded copy kept every old row.
    source_engine = create_engine(f"sqlite:///{legacy_db}", connect_args={"check_same_thread": False})
    with source_engine.connect() as connection:
        assert connection.execute(text("SELECT count(*) FROM library_media")).scalar_one() == 4
        assert connection.execute(text("SELECT count(*) FROM suggested_media")).scalar_one() == 2
    source_engine.dispose()

    inspector = inspect(upgrade_engine)
    tables = set(inspector.get_table_names())
    assert {"playback_sessions", "viewing_record_state", "list_impressions", "library_facts"} <= tables
    assert "on_demand" in {column["name"] for column in inspector.get_columns("library_media")}
    assert "scoring_version" in {
        column["name"] for column in inspector.get_columns("list_impressions")
    }

    with upgrade_engine.connect() as connection:
        assert connection.execute(text("SELECT count(*) FROM library_media")).scalar_one() == 4
        assert connection.execute(text("SELECT count(*) FROM suggested_media")).scalar_one() == 2
        assert connection.execute(text("SELECT count(*) FROM decision_logs")).scalar_one() == 1
        assert connection.execute(text("SELECT count(*) FROM requested_media")).scalar_one() == 1
        assert connection.execute(text("SELECT summary FROM task_runs WHERE id = 1")).scalar_one() == "Legacy run"
        assert connection.execute(
            text("SELECT value FROM app_settings WHERE key = 'suggestions_limit'")
        ).scalar_one() == "7"
        titles = {
            row[0]
            for row in connection.execute(text("SELECT title FROM suggested_media"))
        }
        assert titles == {"Legacy Movie Pick", "Legacy Show Pick"}
        if release == "main":
            assert connection.execute(text("SELECT count(*) FROM stremio_catalog_items")).scalar_one() == 1
            assert connection.execute(text("SELECT count(*) FROM heart_requests")).scalar_one() == 1
            assert connection.execute(text("SELECT count(*) FROM requested_media_supporters")).scalar_one() == 1
            assert connection.execute(text("SELECT count(*) FROM request_outcome_events")).scalar_one() == 1
        else:
            assert {"heart_requests", "stremio_catalog_items"} <= tables

    session_factory = sessionmaker(
        bind=upgrade_engine, autoflush=False, autocommit=False, expire_on_commit=False
    )
    bootstrap = Settings(
        data_dir=data_dir,
        profiles_dir=profiles_dir,
        logs_dir=tmp_path / f"upgraded-{release}" / "logs",
        log_file=tmp_path / f"upgraded-{release}" / "logs" / "vanguarr.log",
        database_url=f"sqlite:///{upgrade_db}",
        jellyfin_base_url="http://jellyfin.test",
        jellyfin_api_key="test-key",
    )
    manager = SettingsManager(bootstrap, session_factory)
    live_settings = manager.sync_bootstrap_defaults()
    assert live_settings.suggestions_limit == 7
    assert live_settings.timezone == "America/New_York"
    assert live_settings.viewing_record_enabled is True
    assert live_settings.library_facts_enabled is True
    assert live_settings.scoring_version == "baseline"

    with upgrade_engine.connect() as connection:
        keys = {row[0] for row in connection.execute(text("SELECT key FROM app_settings"))}
        assert {"viewing_record_enabled", "library_facts_enabled"} <= keys
        assert connection.execute(
            text("SELECT value FROM app_settings WHERE key = 'suggestions_limit'")
        ).scalar_one() == "7"

    fake_jf = FakeJellyfin()
    fake_tmdb = FakeTMDb()
    service = VanguarrService(
        settings=live_settings,
        media_server=SimpleNamespace(),
        seer=SimpleNamespace(),
        tmdb=fake_tmdb,
        llm=SimpleNamespace(),
        session_factory=session_factory,
    )
    service._jellyfin_client = lambda: fake_jf  # type: ignore[method-assign]
    assert service.profile_store.read_payload("alice")["summary_block"] == "Legacy profile for alice."
    assert service.profile_store.read_payload("bob")["summary_block"] == "Legacy profile for bob."

    # Lists before the first fill are the old suggestions, non-empty.
    assert [row.title for row in service.get_suggestions(username="alice")] == ["Legacy Movie Pick"]
    assert [row.title for row in service.get_suggestions(username="bob")] == ["Legacy Show Pick"]

    async def run_scheduled_first_fill() -> None:
        runner = BackgroundEngineRunner(service)
        scheduler = EngineScheduler(live_settings, service, runner)
        scheduler.start()
        try:
            job_ids = {job["id"] for job in scheduler.snapshot()}
            assert {"viewing_record", "library_facts"} <= job_ids

            assert runner.launch_viewing_record(source="scheduler")[0] is True
            await asyncio.gather(*runner._tasks.values())
            # Legacy suggestion rows survive the viewing-record fill (lists never empty).
            assert service.get_suggestions(username="alice")
            assert service.get_suggestions(username="bob")
            assert runner.launch_library_facts(source="scheduler")[0] is True
            await asyncio.gather(*runner._tasks.values())
        finally:
            scheduler.shutdown()

    asyncio.run(run_scheduled_first_fill())

    with session_factory() as session:
        sessions = list(session.scalars(select(PlaybackSession)))
        facts = list(session.scalars(select(LibraryFact)))
        suggestions = list(session.scalars(select(SuggestedMedia)))
        stremio_rows = list(session.scalars(select(StremioCatalogItem)))
    assert {row.username for row in sessions} == {"alice", "bob"}
    assert len(sessions) == 2
    assert {row.status for row in facts} == {"ok"}
    assert len(facts) == 4
    assert {row.title for row in suggestions} == {"Legacy Movie Pick", "Legacy Show Pick"}
    if release == "main":
        assert len(stremio_rows) == 1
        assert stremio_rows[0].title == "The Matrix"

    facts_snapshot = service.get_library_facts_snapshot()
    assert facts_snapshot["with_facts"] == 4
    assert facts_snapshot["due"] == 0
    assert service.get_viewing_record_snapshot()["sessions_total"] == 2

    # Switching to the recipe after the first fill rebuilds real, non-empty lists for both people.
    recipe_settings = live_settings.model_copy(update={"scoring_version": "v041_recipe"})
    recipe_service = VanguarrService(
        settings=recipe_settings,
        media_server=SimpleNamespace(),
        seer=SimpleNamespace(),
        tmdb=fake_tmdb,
        llm=SimpleNamespace(),
        session_factory=session_factory,
    )
    recipe_service._jellyfin_client = lambda: fake_jf  # type: ignore[method-assign]
    result = asyncio.run(recipe_service.run_v041_lists(trigger="upgrade-test"))
    assert result["status"] == "success"
    with session_factory() as session:
        alice_rows = list(
            session.scalars(select(SuggestedMedia).where(SuggestedMedia.username == "alice"))
        )
        bob_rows = list(
            session.scalars(select(SuggestedMedia).where(SuggestedMedia.username == "bob"))
        )
        impressions = list(session.scalars(select(ListImpression)))
    assert alice_rows
    assert bob_rows
    assert {"movie", "tv"} <= {row.media_type for row in alice_rows}
    assert {"movie", "tv"} <= {row.media_type for row in bob_rows}
    assert any(row.scoring_version == "v041_recipe" for row in impressions)


@pytest.mark.parametrize("release", ["0.2.2", "main"])
def test_upgrade_from_release_keeps_data_completes_first_fill_and_keeps_lists_non_empty(
    tmp_path: Path,
    monkeypatch,
    release: str,
) -> None:
    _upgrade_case(tmp_path, monkeypatch, release)
