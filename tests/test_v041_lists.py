import asyncio
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from zoneinfo import ZoneInfo

from app.api.base import ExternalServiceError
from app.core import library_facts, v041_lists, v041_scoring, viewing_record
from app.core.db import Base
from app.core.models import (
    LibraryFact,
    LibraryMedia,
    ListImpression,
    PlaybackSession,
    StremioCatalogItem,
    SuggestedMedia,
    TaskRun,
    V041State,
    ViewingRecordState,
)
from app.core.scheduler import EngineScheduler
from app.core.services import VanguarrService
from app.core.settings import Settings

ALICE_ID = "66456a3a-4cd3-46e3-83ce-254e99d4b09a"
BOB_ID = "11111111-2222-3333-4444-555566667777"
MOVIE_OWNED = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
MOVIE_ONDEMAND = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
SERIES_OWNED = "cccccccc-cccc-cccc-cccc-cccccccccccc"


class FakeJellyfin:
    def __init__(self) -> None:
        self.users = [{"Id": ALICE_ID, "Name": "alice", "Policy": {}}, {"Id": BOB_ID, "Name": "bob", "Policy": {}}]
        self.user_items: dict[str, list[str]] = {ALICE_ID: [], BOB_ID: []}
        self.history: dict[str, list[dict]] = {ALICE_ID: [], BOB_ID: []}
        self.items: dict[str, dict] = {}

    async def list_users(self):
        return list(self.users)

    async def get_played_history_full(self, user_id: str):
        return list(self.history.get(user_id, []))

    async def get_user_library_item_ids(self, user_id: str):
        return list(self.user_items.get(user_id, []))

    async def playback_reporting_query(self, query: str) -> dict:
        raise ExternalServiceError("Jellyfin returned HTTP 404: Not Found")

    async def get_active_sessions(self):
        return []

    async def get_items_by_ids(self, ids):
        return [self.items[item_id] for item_id in ids if item_id in self.items]


class Harness:
    def __init__(self, tmp_path, *, recipe: bool = True, **overrides) -> None:
        tmp_path.mkdir(parents=True, exist_ok=True)
        values = {
            "data_dir": tmp_path / "data",
            "profiles_dir": tmp_path / "profiles",
            "logs_dir": tmp_path / "logs",
            "log_file": tmp_path / "logs" / "vanguarr.log",
            "timezone": "UTC",
            "jellyfin_base_url": "http://jellyfin.test",
            "jellyfin_api_key": "test-key",
            "suggestions_limit": 1,
            "stremio_catalog_limit": 10,
            "stremio_catalog_enabled": True,
        }
        values.update(overrides)
        self.settings = Settings(**values)
        if recipe:
            # The scoring_version field arrives with the V-041 scoring branch.
            object.__setattr__(self.settings, "scoring_version", "v041_recipe")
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

    def add_library_item(
        self,
        item_id: str,
        *,
        title: str,
        media_type: str = "movie",
        tmdb_id: int | None = None,
        imdb_id: str | None = None,
        genres: list[str] | None = None,
        on_demand: bool = False,
    ) -> None:
        with self.session_factory() as session:
            session.add(
                LibraryMedia(
                    source_provider="jellyfin",
                    media_server_id=item_id,
                    media_type=media_type,
                    title=title,
                    sort_title=title.lower(),
                    genres_json=json.dumps(genres or []),
                    state="available",
                    tmdb_id=tmdb_id,
                    imdb_id=imdb_id,
                    on_demand=on_demand,
                )
            )
            session.commit()

    def complete_fill(self) -> None:
        """Give every library title current TMDb facts so the V-041 fill counts as complete."""
        from app.core.v041_contract import v041_title_key

        now = datetime(2026, 1, 1, 0, 0, 0)
        with self.session_factory() as session:
            state = session.get(ViewingRecordState, viewing_record.PLUGIN_IMPORT_KEY)
            if state is None:
                session.add(
                    ViewingRecordState(key=viewing_record.PLUGIN_IMPORT_KEY, value="complete")
                )
            else:
                state.value = "complete"
            for row in session.scalars(select(LibraryMedia)):
                key = v041_title_key(row.media_type, row.tmdb_id, row.title)
                if session.scalar(select(LibraryFact).where(LibraryFact.title_key == key)) is not None:
                    continue
                session.add(
                    LibraryFact(
                        title_key=key,
                        media_type=row.media_type,
                        tmdb_id=row.tmdb_id,
                        imdb_id=row.imdb_id or "",
                        status="ok",
                        facts_json=json.dumps({"certifications": {}}),
                        fetched_at=now,
                        refresh_after=datetime(2099, 1, 1, 0, 0, 0),
                    )
                )
            session.commit()

    def set_import_state(self, value: str) -> None:
        with self.session_factory() as session:
            state = session.get(ViewingRecordState, viewing_record.PLUGIN_IMPORT_KEY)
            if state is None:
                session.add(ViewingRecordState(key=viewing_record.PLUGIN_IMPORT_KEY, value=value))
            else:
                state.value = value
            session.commit()

    def add_session(self, *, source_key: str, username: str = "alice", item_id: str, **overrides) -> None:
        values = {
            "source": "playback_reporting",
            "source_key": source_key,
            "username": username,
            "item_id": item_id,
            "item_type": "Movie",
            "kind": "movie",
            "title": "The Matrix",
            "series_id": "",
            "series_name": "",
            "started_at": datetime(2026, 12, 20, 20, 0, 0),
            "duration_seconds": 6900,
            "device": "Living Room TV",
            "runtime_seconds": 7200,
        }
        values.update(overrides)
        with self.session_factory() as session:
            session.add(PlaybackSession(**values))
            session.commit()


def fake_scorer(result_by_type: dict[str, list[dict]]):
    calls: list[dict] = []

    def score(recipe_input, *, username, **kwargs):
        calls.append({"input": recipe_input, "username": username, "kwargs": kwargs})
        titles = []
        for media_type, entries in result_by_type.items():
            for entry in entries:
                titles.append({"media_type": media_type, **entry})
        return {"schema": "vanguarr.v041.recipe_result.v1", "username": username, "titles": titles}

    score.calls = calls  # type: ignore[attr-defined]
    return score


# ---------------------------------------------------------------------------
# Refresh guards


def test_list_refresh_skips_without_the_recipe_version_or_module(tmp_path, monkeypatch) -> None:
    default = Harness(tmp_path / "default", recipe=False)
    default.add_library_item(MOVIE_OWNED, title="The Matrix", tmdb_id=603, imdb_id="tt0133093")
    result = asyncio.run(default.service.run_v041_lists())
    assert result["status"] == "skipped"
    with default.session_factory() as session:
        assert list(session.scalars(select(TaskRun))) == []

    # Recipe version set, but the scoring module is not available: skip without writing.
    harness = Harness(tmp_path / "no-module")
    harness.add_library_item(MOVIE_OWNED, title="The Matrix", tmdb_id=603, imdb_id="tt0133093")
    monkeypatch.setattr(v041_lists, "_default_scorer", lambda: None)
    result = asyncio.run(harness.service.run_v041_lists())
    assert result["status"] == "skipped"
    assert "not available" in result["summary"]
    with harness.session_factory() as session:
        assert list(session.scalars(select(SuggestedMedia))) == []


# ---------------------------------------------------------------------------
# Snapshot writing and shown-list recording


def test_refresh_writes_snapshots_and_records_scoring_version(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_library_item(MOVIE_OWNED, title="The Matrix", tmdb_id=603, imdb_id="tt0133093", genres=["Action"])
    harness.add_library_item(
        MOVIE_ONDEMAND,
        title="Heat",
        tmdb_id=949,
        imdb_id="tt0113277",
        genres=["Crime"],
        on_demand=True,
    )
    harness.add_library_item(SERIES_OWNED, title="Breaking Bad", media_type="tv", tmdb_id=1396)
    harness.jf.user_items[ALICE_ID] = [MOVIE_OWNED, SERIES_OWNED, MOVIE_ONDEMAND]
    harness.add_session(source_key="pr:1", username="alice", item_id=MOVIE_OWNED)
    harness.add_session(source_key="pr:2", username="bob", item_id=MOVIE_ONDEMAND)
    harness.complete_fill()

    scorer = fake_scorer(
        {
            "movie": [
                {"title_key": "movie:949", "title": "Heat", "score": 3.2, "rank": 1, "reasons": ["matches genres from your viewing", "popular on TMDb (1 votes)"]},
                {"title_key": "movie:603", "title": "The Matrix", "score": 1.1, "rank": 2, "reasons": ["same cast or creators as a watched title"]},
            ],
            "tv": [
                {"title_key": "tv:1396", "title": "Breaking Bad", "score": 2.5, "rank": 1, "reasons": ["matches themes from your viewing"]},
            ],
        }
    )
    result = asyncio.run(v041_lists.refresh_v041_lists(harness.service, scorer=scorer, trigger="test"))
    assert result["status"] == "success"
    assert result["detail"]["users"] == 2
    assert len(scorer.calls) == 2

    # The scorer receives the agreed section 5 input.
    alice_input = next(call["input"] for call in scorer.calls if call["username"] == "alice")
    assert alice_input["username"] == "alice"
    assert alice_input["allowed_title_keys"] == ["movie:603", "movie:949", "tv:1396"]
    assert set(alice_input["household"]) == {"bob"}
    assert [entry["title_key"] for entry in alice_input["library_titles"]] == ["movie:949", "movie:603", "tv:1396"]
    assert alice_input["viewing"]["events"][0]["event_id"] == "session:pr:1"

    # Per-type limit 1: one movie and one show per user, ranked 1 within their type.
    with harness.session_factory() as session:
        rows = list(session.scalars(select(SuggestedMedia).where(SuggestedMedia.username == "alice")))
    assert {(row.media_type, row.title, row.rank) for row in rows} == {
        ("movie", "Heat", 1),
        ("tv", "Breaking Bad", 1),
    }
    heat = next(row for row in rows if row.title == "Heat")
    assert heat.score == 3.2
    assert heat.tmdb_id == 949 and heat.imdb_id == "tt0113277"
    assert heat.reasoning == "matches genres from your viewing; popular on TMDb (1 votes)"
    assert heat.jellyfin_user_id == ALICE_ID
    payload = json.loads(heat.payload_json)
    assert payload["title_key"] == "movie:949"
    assert payload["scoring_version"] == "v041_recipe"
    assert payload["recipe"]["rank"] == 1

    # Stremio catalog lists only on-demand titles that can be streamed.
    with harness.session_factory() as session:
        stremio_rows = list(session.scalars(select(StremioCatalogItem).where(StremioCatalogItem.username == "alice")))
    assert len(stremio_rows) == 1
    assert stremio_rows[0].title == "Heat"
    assert stremio_rows[0].stremio_type == "movie"
    assert stremio_rows[0].imdb_id == "tt0113277"
    assert stremio_rows[0].sources == "v041_recipe"
    assert stremio_rows[0].confidence == 3.2

    # Every shown list is recorded with its scoring version.
    with harness.session_factory() as session:
        impressions = list(session.scalars(select(ListImpression).where(ListImpression.username == "alice")))
    by_list = {row.list_key: row for row in impressions}
    assert set(by_list) == {"suggested_movies", "suggested_shows", "stremio_movies"}
    assert all(row.scoring_version == "v041_recipe" for row in impressions)
    assert by_list["suggested_movies"].title == "Heat"
    assert by_list["stremio_movies"].title == "Heat"

    # A second run replaces the snapshot instead of appending duplicates.
    asyncio.run(v041_lists.refresh_v041_lists(harness.service, scorer=scorer))
    with harness.session_factory() as session:
        assert len(list(session.scalars(select(SuggestedMedia).where(SuggestedMedia.username == "alice")))) == 2
        impressions = list(session.scalars(select(ListImpression).where(ListImpression.username == "alice")))
    assert {row.list_key: row.times_shown for row in impressions}["suggested_movies"] == 2


def test_refresh_uses_real_v041_scoring_for_recipe_and_starter_profiles(tmp_path) -> None:
    harness = Harness(tmp_path, suggestions_limit=20)
    assert v041_lists._default_scorer() is v041_scoring.score_recipe
    item_ids = [
        "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
        "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
        "cccccccc-cccc-cccc-cccc-cccccccccccc",
        "dddddddd-dddd-dddd-dddd-dddddddddddd",
        "eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee",
        "ffffffff-ffff-ffff-ffff-ffffffffffff",
    ]
    harness.add_library_item(item_ids[0], title="The Matrix", tmdb_id=603, genres=["Action"])
    harness.add_library_item(item_ids[1], title="Heat", tmdb_id=949, genres=["Crime"], on_demand=True)
    harness.add_library_item(item_ids[2], title="Arrival", tmdb_id=100, genres=["Sci-Fi"])
    harness.add_library_item(item_ids[3], title="Unwatched Film", tmdb_id=101, genres=["Drama"])
    harness.add_library_item(item_ids[4], title="Breaking Bad", media_type="tv", tmdb_id=1396, genres=["Crime"])
    harness.add_library_item(item_ids[5], title="The Good Place", media_type="tv", tmdb_id=1397, genres=["Comedy"])
    harness.jf.user_items[ALICE_ID] = list(item_ids)
    harness.jf.user_items[BOB_ID] = list(item_ids)

    harness.complete_fill()

    # Alice has 3 really watched titles, so the real RECIPE scoring branch runs.
    for index, item_id in enumerate(item_ids[:3], start=1):
        harness.add_session(
            source_key=f"pr:{index}",
            username="alice",
            item_id=item_id,
            title=("The Matrix", "Heat", "Arrival")[index - 1],
            runtime_seconds=7200,
        )

    # Bob has one real watched title (so his history is fetched) plus the exact live phantom
    # shape in Jellyfin history: Played=true, PlayCount=0, LastPlayedDate=null, no session. The
    # phantom must not mark Heat watched; Bob is still thin and gets the starter list, and Heat
    # can be suggested.
    harness.add_session(
        source_key="pr:bob-1",
        username="bob",
        item_id=item_ids[2],
        title="Arrival",
        runtime_seconds=7200,
    )
    harness.jf.history[BOB_ID] = [
        {
            "Id": item_ids[1],
            "Name": "Heat",
            "Type": "Movie",
            "UserData": {"Played": True, "PlayCount": 0, "LastPlayedDate": None},
        }
    ]

    result = asyncio.run(v041_lists.refresh_v041_lists(harness.service, trigger="test"))
    assert result["status"] == "success"
    assert result["detail"]["diagnostics"]["history_phantom"] == 1

    with harness.session_factory() as session:
        alice_rows = list(session.scalars(select(SuggestedMedia).where(SuggestedMedia.username == "alice")))
        bob_rows = list(session.scalars(select(SuggestedMedia).where(SuggestedMedia.username == "bob")))
        impressions = list(session.scalars(select(ListImpression).where(ListImpression.username == "bob")))

    alice_titles = {row.title for row in alice_rows}
    assert alice_titles == {"Unwatched Film", "Breaking Bad", "The Good Place"}
    assert "The Matrix" not in alice_titles and "Heat" not in alice_titles
    assert all(json.loads(row.payload_json)["recipe"]["label"] == "recipe" for row in alice_rows)
    assert all("group_contributions" in json.loads(row.payload_json)["recipe"] for row in alice_rows)

    bob_titles = {row.title for row in bob_rows}
    assert {"Unwatched Film", "Breaking Bad", "The Good Place"}.issubset(bob_titles)
    assert "Heat" in bob_titles  # phantom is not a play, so it stays suggestable
    assert "Arrival" not in bob_titles  # Bob's one real play is still excluded
    assert {"movie", "tv"} == {row.media_type for row in bob_rows}
    assert all(json.loads(row.payload_json)["recipe"]["label"] == "starter" for row in bob_rows)
    assert all("starter_components" in json.loads(row.payload_json)["recipe"] for row in bob_rows)
    assert all(row.scoring_version == "v041_recipe" for row in impressions)
    assert {"suggested_movies", "suggested_shows"}.issubset({row.list_key for row in impressions})


def test_starter_stremio_catalog_fills_from_on_demand_titles(tmp_path) -> None:
    harness = Harness(tmp_path, suggestions_limit=20, stremio_catalog_limit=4)
    all_ids: list[str] = []
    for index in range(25):
        movie_id = f"owned-movie-{index:02d}"
        show_id = f"owned-show-{index:02d}"
        harness.add_library_item(
            movie_id,
            title=f"A Owned Movie {index:02d}",
            tmdb_id=1000 + index,
            imdb_id=f"tt{1000 + index}",
        )
        harness.add_library_item(
            show_id,
            title=f"A Owned Show {index:02d}",
            media_type="tv",
            tmdb_id=3000 + index,
        )
        all_ids.extend([movie_id, show_id])
    on_demand_keys: set[str] = set()
    for index in range(4):
        movie_id = f"stream-movie-{index:02d}"
        show_id = f"stream-show-{index:02d}"
        movie_tmdb = 2000 + index
        show_tmdb = 4000 + index
        harness.add_library_item(
            movie_id,
            title=f"Z Stream Movie {index:02d}",
            tmdb_id=movie_tmdb,
            imdb_id=f"tt{movie_tmdb}",
            on_demand=True,
        )
        harness.add_library_item(
            show_id,
            title=f"Z Stream Show {index:02d}",
            media_type="tv",
            tmdb_id=show_tmdb,
            imdb_id=f"tt{show_tmdb}",
            on_demand=True,
        )
        all_ids.extend([movie_id, show_id])
        on_demand_keys.update({f"movie:{movie_tmdb}", f"tv:{show_tmdb}"})
    harness.jf.user_items[ALICE_ID] = list(all_ids)
    harness.jf.user_items[BOB_ID] = list(all_ids)
    harness.complete_fill()

    result = asyncio.run(v041_lists.refresh_v041_lists(harness.service, trigger="test"))
    assert result["status"] == "success"

    with harness.session_factory() as session:
        alice_suggestions = list(
            session.scalars(select(SuggestedMedia).where(SuggestedMedia.username == "alice"))
        )
        alice_stremio = list(
            session.scalars(select(StremioCatalogItem).where(StremioCatalogItem.username == "alice"))
        )
    assert len(alice_suggestions) == 40  # starter suggestions stay 20 movies + 20 shows
    assert all(json.loads(row.payload_json)["recipe"]["label"] == "starter" for row in alice_suggestions)
    assert len(alice_stremio) == 4  # stremio_catalog_limit, filled from on-demand titles
    assert all(
        json.loads(row.payload_json)["title_key"] in on_demand_keys
        for row in alice_stremio
    )
    assert {row.media_type for row in alice_stremio} == {"movie", "tv"}


def test_stremio_part_is_skipped_when_the_catalog_is_disabled(tmp_path) -> None:
    harness = Harness(tmp_path, stremio_catalog_enabled=False)
    harness.add_library_item(MOVIE_ONDEMAND, title="Heat", tmdb_id=949, imdb_id="tt0113277", on_demand=True)
    harness.jf.user_items[ALICE_ID] = [MOVIE_ONDEMAND]
    harness.complete_fill()
    scorer = fake_scorer({"movie": [{"title_key": "movie:949", "title": "Heat", "score": 1.0, "rank": 1}]})
    asyncio.run(v041_lists.refresh_v041_lists(harness.service, scorer=scorer))
    with harness.session_factory() as session:
        assert list(session.scalars(select(StremioCatalogItem))) == []
        # Suggested For You is still recorded; only the Stremio lists are absent.
        impressions = list(session.scalars(select(ListImpression)))
    assert {row.list_key for row in impressions} == {"suggested_movies"}


# ---------------------------------------------------------------------------
# Triggers and the feedback counter


def test_finishing_a_title_triggers_a_list_refresh(tmp_path, monkeypatch) -> None:
    harness = Harness(tmp_path)
    harness.add_library_item(MOVIE_OWNED, title="The Matrix", tmdb_id=603)
    harness.jf.items[MOVIE_OWNED] = {
        "Id": MOVIE_OWNED,
        "Type": "Movie",
        "RunTimeTicks": 7200 * 10_000_000,
        "Name": "The Matrix",
    }
    harness.jf.user_items[ALICE_ID] = [MOVIE_OWNED]

    calls: list[str] = []

    async def fake_refresh(service, *, trigger="manual", **kwargs):
        calls.append(trigger)
        return {"status": "success", "summary": "refreshed"}

    monkeypatch.setattr(v041_lists, "refresh_v041_lists", fake_refresh)

    # Plugin rows: row 1 finished the movie (7200 of 7200), row 2 only started another day's
    # partial watch should not matter; the plugin path marks played rows via PlayDuration.
    rows = [
        {
            "rowid": 1,
            "DateCreated": "2026-12-30 20:00:00",
            "UserId": ALICE_ID.replace("-", ""),
            "ItemId": MOVIE_OWNED.replace("-", ""),
            "ItemType": "Movie",
            "ItemName": "The Matrix",
            "PlaybackMethod": "DirectPlay",
            "ClientName": "Jellyfin Web",
            "DeviceName": "Living Room TV",
            "PlayDuration": 7200,
        }
    ]

    async def fake_query(query: str) -> dict:
        if "rowid > 0" in query:
            columns = [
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
            return {
                "colums": columns,
                "results": [[str(row[column.lower() if column == "RowId" else column]) for column in columns] for row in rows],
                "message": "",
            }
        return {"colums": [], "results": [], "message": "Query executed, no data returned."}

    harness.jf.playback_reporting_query = fake_query  # type: ignore[method-assign]
    result = asyncio.run(harness.service.run_viewing_record(trigger_source="test", now=datetime(2026, 12, 31, 12, 0, 0)))
    assert result["status"] == "success"
    assert result["detail"]["finished_sessions"] == 1
    assert result["detail"]["list_refresh"]["status"] == "success"
    assert calls == ["after_finish"]


def test_list_feedback_counts_started_titles_that_had_been_shown(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_library_item(MOVIE_OWNED, title="The Matrix", tmdb_id=603)
    harness.add_library_item(MOVIE_ONDEMAND, title="Heat", tmdb_id=949)
    harness.add_session(source_key="pr:1", username="alice", item_id=MOVIE_OWNED)
    harness.add_session(source_key="pr:2", username="bob", item_id=MOVIE_ONDEMAND)
    with harness.session_factory() as session:
        session.add(
            ListImpression(
                username="alice",
                list_key="suggested_movies",
                media_type="movie",
                title_key="tmdb:603",
                title="The Matrix",
                first_shown_at=datetime(2026, 12, 1),
                last_shown_at=datetime(2026, 12, 1),
                scoring_version="v041_recipe",
                played_at=datetime(2026, 12, 20, 20, 0, 0),
            )
        )
        session.add(
            ListImpression(
                username="alice",
                list_key="suggested_movies",
                media_type="movie",
                title_key="tmdb:999",
                title="Never Played",
                first_shown_at=datetime(2026, 12, 1),
                last_shown_at=datetime(2026, 12, 1),
                scoring_version="v041_recipe",
            )
        )
        session.commit()

    feedback = harness.service.get_list_feedback()
    assert feedback["started_titles"] == 2
    assert feedback["started_after_list"] == 1
    assert feedback["share_after_list"] == 0.5
    assert feedback["impressions"] == 2
    assert feedback["impressions_played"] == 1
    assert feedback["by_scoring_version"] == {"v041_recipe": 2}


# ---------------------------------------------------------------------------
# First fill gate (fix 3), settings note and startup kickoff


def test_list_refresh_waits_until_the_first_fill_is_complete(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.service.tmdb.enabled = True
    harness.add_library_item(MOVIE_OWNED, title="The Matrix", tmdb_id=603, imdb_id="tt0133093")
    harness.jf.user_items[ALICE_ID] = [MOVIE_OWNED]
    harness.set_import_state("complete")
    harness.add_session(source_key="pr:1", item_id=MOVIE_OWNED)
    scorer = fake_scorer({"movie": [{"title_key": "movie:603", "title": "The Matrix", "score": 1.0, "rank": 1}]})

    waiting = asyncio.run(v041_lists.refresh_v041_lists(harness.service, scorer=scorer, trigger="test"))
    assert waiting["status"] == "waiting"
    assert "1 library title(s) still need TMDb facts" in waiting["summary"]
    assert waiting["fill"] == {
        "facts_pending": 1,
        "details_pending": 0,
        "import_pending": False,
        "library_empty": False,
        "library_titles": 1,
        "library_sync_enabled": True,
        "media_server_ready": True,
        "completed_at": None,
        "complete": False,
    }
    assert scorer.calls == []
    with harness.session_factory() as session:
        assert list(session.scalars(select(SuggestedMedia))) == []
        assert list(session.scalars(select(TaskRun))) == []

    # Item details pending also holds the lists back (session without resolved runtime).
    harness.add_session(source_key="pr:2", item_id=MOVIE_OWNED, runtime_seconds=None)
    harness.complete_fill()
    waiting = asyncio.run(v041_lists.refresh_v041_lists(harness.service, scorer=scorer))
    assert waiting["status"] == "waiting"
    assert "1 session(s) still need item details" in waiting["summary"]
    assert scorer.calls == []

    # Fill complete: the refresh runs.
    with harness.session_factory() as session:
        row = session.scalar(select(PlaybackSession).where(PlaybackSession.source_key == "pr:2"))
        row.runtime_seconds = 7200
        session.commit()
    done = asyncio.run(v041_lists.refresh_v041_lists(harness.service, scorer=scorer))
    assert done["status"] == "success"
    assert {call["username"] for call in scorer.calls} == {"alice", "bob"}
    snapshot = harness.service.get_v041_lists_snapshot()
    fill = snapshot["fill"]
    assert fill["facts_pending"] == 0
    assert fill["details_pending"] == 0
    assert fill["import_pending"] is False
    assert fill["complete"] is True
    assert isinstance(fill["completed_at"], str) and fill["completed_at"]


def test_list_refresh_unblocks_after_deleted_item_details_are_marked_not_found(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_library_item(MOVIE_OWNED, title="The Matrix", tmdb_id=603, imdb_id="tt0133093")
    harness.jf.user_items[ALICE_ID] = [MOVIE_OWNED]
    harness.jf.items = {}  # Jellyfin no longer returns the session's item
    harness.add_session(source_key="pr:gone", item_id=MOVIE_OWNED, runtime_seconds=None)
    harness.complete_fill()
    scorer = fake_scorer({"movie": [{"title_key": "movie:603", "title": "The Matrix", "score": 1.0, "rank": 1}]})

    waiting = asyncio.run(v041_lists.refresh_v041_lists(harness.service, scorer=scorer))
    assert waiting["status"] == "waiting"
    assert "1 session(s) still need item details" in waiting["summary"]

    # The viewing-record sync marks the vanished item not-found (runtime 0), not a permanent
    # NULL: the first fill completes and the refresh is no longer held back.
    viewing_record_result = asyncio.run(harness.service.run_viewing_record(trigger_source="test"))
    assert viewing_record_result["status"] in {"success", "partial"}
    assert harness.service.get_v041_fill_status()["details_pending"] == 0

    done = asyncio.run(v041_lists.refresh_v041_lists(harness.service, scorer=scorer))
    assert done["status"] == "success"
    assert "alice" in {call["username"] for call in scorer.calls}


def test_list_refresh_waits_while_playback_reporting_import_is_pending(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_library_item(MOVIE_OWNED, title="The Matrix", tmdb_id=603, imdb_id="tt0133093")
    harness.jf.user_items[ALICE_ID] = [MOVIE_OWNED]
    harness.add_session(source_key="pr:1", item_id=MOVIE_OWNED)
    harness.complete_fill()
    scorer = fake_scorer({"movie": [{"title_key": "movie:603", "title": "The Matrix", "score": 1.0, "rank": 1}]})

    # The capped Playback Reporting import has rows left: the fill counts the not-yet-imported
    # sessions as pending and the lists stay on today's scoring.
    with harness.session_factory() as session:
        state = session.get(ViewingRecordState, viewing_record.PLUGIN_IMPORT_KEY)
        state.value = "pending"
        session.commit()
    waiting = asyncio.run(v041_lists.refresh_v041_lists(harness.service, scorer=scorer))
    assert waiting["status"] == "waiting"
    assert "the Playback Reporting import is still catching up" in waiting["summary"]
    assert waiting["fill"]["import_pending"] is True
    assert waiting["fill"]["complete"] is False
    assert scorer.calls == []

    class FakeRunner:
        def __init__(self) -> None:
            self.launched: list[tuple[str, str]] = []

        def launch_viewing_record(self, *, source: str = "manual"):
            self.launched.append(("viewing_record", source))
            return True, "queued"

    runner = FakeRunner()
    assert v041_lists.kickoff_fill_if_pending(harness.service, runner) == ["viewing_record"]
    assert runner.launched == [("viewing_record", "upgrade")]

    # Import caught up: the refresh runs.
    with harness.session_factory() as session:
        state = session.get(ViewingRecordState, viewing_record.PLUGIN_IMPORT_KEY)
        state.value = "complete"
        session.commit()
    done = asyncio.run(v041_lists.refresh_v041_lists(harness.service, scorer=scorer))
    assert done["status"] == "success"
    assert {call["username"] for call in scorer.calls} == {"alice", "bob"}


def test_seasonal_damping_is_on_by_default_for_the_recipe_and_only_wired_through_it(tmp_path) -> None:
    calls: list[dict] = []

    def scorer(recipe_input, **kwargs):
        calls.append({"input": recipe_input, "kwargs": kwargs})
        return {"schema": "vanguarr.v041.recipe_result.v1", "username": kwargs.get("username"), "titles": []}

    from app.core.settings import Settings as _Settings

    assert _Settings().seasonal_damping_enabled is True

    default = Harness(tmp_path / "default")
    default.add_library_item(MOVIE_OWNED, title="The Matrix", tmdb_id=603, imdb_id="tt0133093")
    default.jf.user_items[ALICE_ID] = [MOVIE_OWNED]
    default.add_session(source_key="pr:1", item_id=MOVIE_OWNED)
    default.complete_fill()
    result = asyncio.run(
        v041_lists.refresh_v041_lists(
            default.service, scorer=scorer, now=datetime(2026, 1, 15, 12, 0, 0)
        )
    )
    assert result["status"] == "success"
    assert calls
    for call in calls:
        assert call["kwargs"]["damp_out_of_season"] is True
        assert call["kwargs"]["reference_ts"] == datetime(
            2026, 1, 15, 12, 0, 0, tzinfo=timezone.utc
        ).timestamp()
    assert default.service.get_v041_lists_snapshot()["seasonal_damping_enabled"] is True

    calls.clear()
    off = Harness(tmp_path / "off", seasonal_damping_enabled=False)
    off.add_library_item(MOVIE_OWNED, title="The Matrix", tmdb_id=603, imdb_id="tt0133093")
    off.jf.user_items[ALICE_ID] = [MOVIE_OWNED]
    off.add_session(source_key="pr:1", item_id=MOVIE_OWNED)
    off.complete_fill()
    result = asyncio.run(
        v041_lists.refresh_v041_lists(
            off.service, scorer=scorer, now=datetime(2026, 1, 15, 12, 0, 0)
        )
    )
    assert result["status"] == "success"
    assert calls
    assert all(set(call["kwargs"]) == {"username"} for call in calls)
    assert off.service.get_v041_lists_snapshot()["seasonal_damping_enabled"] is False


def test_fresh_install_fill_finishes_and_lists_build_without_history_tmdb_or_model(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.service.tmdb.enabled = False  # no TMDb key
    harness.service.llm = SimpleNamespace()  # no model configured
    harness.add_library_item(MOVIE_OWNED, title="The Matrix", tmdb_id=603, imdb_id="tt0133093")
    harness.jf.user_items[ALICE_ID] = [MOVIE_OWNED]
    harness.set_import_state("complete")
    # No watch history and no sessions at all.

    fill = v041_lists.fill_status(harness.service)
    assert fill["facts_pending"] == 0  # TMDb is not configured: nothing to wait for
    assert fill["details_pending"] == 0
    assert fill["import_pending"] is False
    assert fill["complete"] is True

    result = asyncio.run(v041_lists.refresh_v041_lists(harness.service, trigger="fresh"))
    assert result["status"] == "success"
    with harness.session_factory() as session:
        rows = list(session.scalars(select(SuggestedMedia)))
    assert rows
    assert all(row.username == "alice" for row in rows)
    # Every stored list row carries the recipe scoring version.
    assert all("v041_recipe" in (row.payload_json or "") for row in rows)
    assert all(row.rank >= 1 for row in rows)


def test_kickoff_launches_first_fill_work_only_when_sources_are_ready(tmp_path) -> None:
    class FakeRunner:
        def __init__(self) -> None:
            self.launched: list[tuple[str, str]] = []

        def launch_library_facts(self, *, source: str = "manual"):
            self.launched.append(("library_facts", source))
            return True, "queued"

        def launch_viewing_record(self, *, source: str = "manual"):
            self.launched.append(("viewing_record", source))
            return True, "queued"

    harness = Harness(tmp_path)
    harness.add_library_item(MOVIE_OWNED, title="The Matrix", tmdb_id=603)
    harness.add_session(source_key="pr:1", item_id=MOVIE_OWNED, runtime_seconds=None)

    # TMDb not configured and items pending: only the viewing-record details pass starts.
    runner = FakeRunner()
    assert v041_lists.kickoff_fill_if_pending(harness.service, runner) == ["viewing_record"]
    assert runner.launched == [("viewing_record", "upgrade")]

    # With TMDb enabled both passes start; once complete nothing starts.
    harness.service.tmdb = SimpleNamespace(enabled=True)
    runner = FakeRunner()
    assert v041_lists.kickoff_fill_if_pending(harness.service, runner) == ["library_facts", "viewing_record"]

    harness.complete_fill()
    with harness.session_factory() as session:
        row = session.scalar(select(PlaybackSession).where(PlaybackSession.source_key == "pr:1"))
        row.runtime_seconds = 7200
        session.commit()
    runner = FakeRunner()
    assert v041_lists.kickoff_fill_if_pending(harness.service, runner) == []
    assert runner.launched == []


def test_settings_page_shows_the_first_fill_note_while_pending(tmp_path, monkeypatch) -> None:
    from sqlalchemy import delete

    import app.main as main_module

    with TestClient(main_module.app) as client:
        service = main_module.app.state.vanguarr
        # A configured TMDb is what makes pending facts meaningful (without one nothing could
        # be fetched, so the fill no longer waits for facts).
        monkeypatch.setattr(type(service.tmdb), "enabled", property(lambda self: True))
        item_id = "ffffffff-ffff-ffff-ffff-fffffffffff1"
        fact_key = "movie:999999"
        with service.session_scope() as session:
            state = session.get(ViewingRecordState, viewing_record.PLUGIN_IMPORT_KEY)
            if state is None:
                session.add(
                    ViewingRecordState(key=viewing_record.PLUGIN_IMPORT_KEY, value="complete")
                )
            else:
                state.value = "complete"
            session.execute(delete(V041State).where(V041State.key == "first_fill_complete_at"))
            session.add(
                LibraryMedia(
                    source_provider="jellyfin",
                    media_server_id=item_id,
                    media_type="movie",
                    title="Fill Note Film",
                    sort_title="fill note film",
                    state="available",
                    tmdb_id=999999,
                )
            )
        try:
            # Pending facts and no milestone yet: the in-progress note is shown.
            page = client.get("/settings/scheduling")
            assert page.status_code == 200
            assert "data-v041-fill-note" in page.text
            assert "V-041 First Fill In Progress" in page.text
            assert "data-v041-fill-done" not in page.text

            # Facts arrive: the first fill is observed complete, the milestone is stored, and
            # the status page shows the date and the waiting count.
            with service.session_scope() as session:
                session.add(
                    LibraryFact(
                        title_key=fact_key,
                        media_type="movie",
                        tmdb_id=999999,
                        status="ok",
                        facts_json=json.dumps({"certifications": {}}),
                        fetched_at=datetime(2026, 1, 1),
                        refresh_after=datetime(2099, 1, 1),
                    )
                )
            page = client.get("/settings/library-facts")
            assert page.status_code == 200
            assert "data-v041-fill-done" in page.text
            assert "data-v041-fill-note" not in page.text
            assert "V-041 first fill done on 20" in page.text
            assert "0 title(s) waiting for facts" in page.text

            # A later gap (stale/removed fact) never turns the fill incomplete again.
            with service.session_scope() as session:
                session.execute(delete(LibraryFact).where(LibraryFact.title_key == fact_key))
            page = client.get("/settings/library-facts")
            assert page.status_code == 200
            assert "data-v041-fill-done" in page.text
            assert "data-v041-fill-note" not in page.text
            assert "1 title(s) waiting for facts" in page.text
        finally:
            with service.session_scope() as session:
                session.execute(delete(LibraryMedia).where(LibraryMedia.media_server_id == item_id))
                session.execute(delete(LibraryFact).where(LibraryFact.title_key == fact_key))
                session.execute(delete(V041State).where(V041State.key == "first_fill_complete_at"))


def test_unresolved_episodes_are_not_counted_as_started_titles(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_session(
        source_key="pr:ep",
        item_id="dddddddd-dddd-dddd-dddd-ddddddddddd9",
        kind="episode",
        title="Band of Brothers S01E06",
        series_id="",
        series_name="",
        runtime_seconds=3600,
        item_type="Episode",
    )
    feedback = harness.service.get_list_feedback()
    assert feedback["started_titles"] == 0


# ---------------------------------------------------------------------------
# Scheduling, settings and API


class FakeRunner:
    def __init__(self) -> None:
        self.started: list[str] = []

    async def launch_profile_architect_async(self):
        self.started.append("profile_architect")
        return True, "queued"

    async def launch_decision_engine_async(self):
        self.started.append("decision_engine")
        return True, "queued"

    async def launch_library_sync_async(self):
        self.started.append("library_sync")
        return True, "queued"

    async def launch_request_status_sync_async(self):
        self.started.append("request_status_sync")
        return True, "queued"

    async def launch_stremio_catalog_async(self):
        self.started.append("stremio_catalog")
        return True, "queued"

    async def launch_heart_requests_async(self):
        self.started.append("heart_requests")
        return True, "queued"

    async def launch_viewing_record_async(self):
        self.started.append("viewing_record")
        return True, "queued"

    async def launch_library_facts_async(self):
        self.started.append("library_facts")
        return True, "queued"

    async def launch_v041_lists_async(self):
        self.started.append("v041_lists")
        return True, "queued"


class FakeSettingsManager:
    def __init__(self, current: Settings) -> None:
        self.current = current

    def snapshot(self, *, force: bool = False) -> Settings:
        return self.current


def test_scheduler_registers_v041_lists_only_for_the_recipe_version(tmp_path) -> None:
    async def scenario(recipe: bool) -> set[str]:
        settings = Settings(
            data_dir=tmp_path / "data",
            profiles_dir=tmp_path / "profiles",
            logs_dir=tmp_path / "logs",
            log_file=tmp_path / "logs" / "vanguarr.log",
            timezone="America/New_York",
            scheduler_enabled=True,
        )
        if recipe:
            object.__setattr__(settings, "scoring_version", "v041_recipe")
        scheduler = EngineScheduler(FakeSettingsManager(settings), SimpleNamespace(), FakeRunner())
        scheduler.start()
        jobs = {job["id"] for job in scheduler.snapshot()}
        scheduler.shutdown()
        return jobs

    baseline_jobs = asyncio.run(scenario(False))
    assert "v041_lists" not in baseline_jobs
    recipe_jobs = asyncio.run(scenario(True))
    assert "v041_lists" in recipe_jobs


def test_dashboard_shows_the_list_feedback_tile(tmp_path) -> None:
    from sqlalchemy import delete

    from app.main import app

    username = "tile-test-user"
    item_id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaab"

    with TestClient(app) as client:
        # Empty state first: the tile is present and explains what will fill it.
        page = client.get("/")
        assert page.status_code == 200
        assert "List Feedback" in page.text
        assert "data-list-feedback-tile" in page.text
        assert "had been on a list before playing" in page.text

        service = app.state.vanguarr
        try:
            with service.session_scope() as session:
                session.add(
                    PlaybackSession(
                        source="playback_reporting",
                        source_key="test-tile:1",
                        username=username,
                        item_id=item_id,
                        item_type="Movie",
                        kind="movie",
                        title="Tile Test Film",
                        started_at=datetime(2026, 12, 30, 20, 0, 0),
                        duration_seconds=6900,
                        runtime_seconds=7200,
                        device="Test",
                        is_tiny=False,
                        is_autoplay=False,
                        is_invalid=False,
                    )
                )
                session.add(
                    ListImpression(
                        username=username,
                        list_key="suggested_movies",
                        media_type="movie",
                        title_key="name:movie:tile-test-film",
                        title="Tile Test Film",
                        first_shown_at=datetime(2026, 12, 1),
                        last_shown_at=datetime(2026, 12, 1),
                        scoring_version="v041_recipe",
                        played_at=datetime(2026, 12, 30, 20, 0, 0),
                    )
                )

            feedback = client.get("/api/settings/v041-lists/status").json()["snapshot"]["list_feedback"]
            assert feedback["started_titles"] >= 1
            assert feedback["started_after_list"] >= 1

            page = client.get("/")
            assert page.status_code == 200
            assert f"{feedback['started_after_list']} of {feedback['started_titles']}" in page.text
        finally:
            with service.session_scope() as session:
                session.execute(delete(PlaybackSession).where(PlaybackSession.source_key == "test-tile:1"))
                session.execute(delete(ListImpression).where(ListImpression.username == username))


def test_status_endpoint_and_scheduling_setting_are_visible(tmp_path) -> None:
    from app.main import app

    with TestClient(app) as client:
        status = client.get("/api/settings/v041-lists/status")
        assert status.status_code == 200
        payload = status.json()
        assert payload["ok"] is True
        assert "scoring_version" in payload["snapshot"]
        assert "list_feedback" in payload["snapshot"]
        page = client.get("/settings/scheduling")
        assert page.status_code == 200
        assert "V-041 List Refresh Schedule" in page.text
