import asyncio
import json
from datetime import datetime, timedelta
from types import SimpleNamespace

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from app.api.base import ExternalServiceError
from app.api.jellyfin import JellyfinClient
from app.core import v041_export, viewing_merge
from app.core.db import Base
from app.core.models import LibraryFact, LibraryMedia, PlaybackSession
from app.core.services import VanguarrService
from app.core.settings import Settings
from app.core.v041_contract import JUDGE_EXPORT_SCHEMA, VIEWING_SCHEMA

ALICE_ID = "66456a3a-4cd3-46e3-83ce-254e99d4b09a"
BOB_ID = "11111111-2222-3333-4444-555566667777"
MOVIE_ITEM = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
MOVIE_OTHER = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
SERIES_ID = "cccccccc-cccc-cccc-cccc-cccccccccccc"
EP_ITEM = "dddddddd-dddd-dddd-dddd-ddddddddddd1"
EP_ITEM_NOSESSION = "dddddddd-dddd-dddd-dddd-ddddddddddd2"


class FakeJellyfin:
    def __init__(self) -> None:
        self.users = [{"Id": ALICE_ID, "Name": "alice", "Policy": {}}, {"Id": BOB_ID, "Name": "bob", "Policy": {}}]
        self.history: dict[str, list[dict]] = {ALICE_ID: [], BOB_ID: []}
        self.user_items: dict[str, list[str]] = {ALICE_ID: [], BOB_ID: []}
        self.fail_history: set[str] = set()
        self.fail_access: set[str] = set()
        self.fail_users = False
        self.history_calls: list[str] = []
        self.access_calls: list[str] = []

    async def list_users(self):
        if self.fail_users:
            raise ExternalServiceError("Jellyfin request failed: connection refused")
        return list(self.users)

    async def get_played_history_full(self, user_id: str):
        self.history_calls.append(user_id)
        if user_id in self.fail_history:
            raise ExternalServiceError("Jellyfin returned HTTP 500: boom")
        return list(self.history.get(user_id, []))

    async def get_user_library_item_ids(self, user_id: str):
        self.access_calls.append(user_id)
        if user_id in self.fail_access:
            raise ExternalServiceError("Jellyfin returned HTTP 500: boom")
        return list(self.user_items.get(user_id, []))


class Harness:
    def __init__(self, tmp_path, **overrides) -> None:
        tmp_path.mkdir(parents=True, exist_ok=True)
        values = {
            "data_dir": tmp_path / "data",
            "profiles_dir": tmp_path / "profiles",
            "logs_dir": tmp_path / "logs",
            "log_file": tmp_path / "logs" / "vanguarr.log",
            "timezone": "UTC",
            "jellyfin_base_url": "http://jellyfin.test",
            "jellyfin_api_key": "test-key",
        }
        values.update(overrides)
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

    def add_library_item(
        self,
        item_id: str,
        *,
        title: str,
        media_type: str = "movie",
        tmdb_id: int | None = None,
        genres: list[str] | None = None,
        state: str = "available",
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
                    state=state,
                    tmdb_id=tmdb_id,
                )
            )
            session.commit()

    def add_session(
        self,
        *,
        source_key: str,
        username: str = "alice",
        item_id: str,
        kind: str = "movie",
        title: str = "The Matrix",
        series_id: str = "",
        series_name: str = "",
        started_at: datetime = datetime(2026, 12, 20, 20, 0, 0),
        duration: int = 6900,
        runtime: int | None = 7200,
        device: str = "Living Room TV",
        source: str = "playback_reporting",
        is_tiny: bool = False,
        is_autoplay: bool = False,
        is_invalid: bool = False,
    ) -> None:
        with self.session_factory() as session:
            session.add(
                PlaybackSession(
                    source=source,
                    source_key=source_key,
                    username=username,
                    item_id=item_id,
                    item_type="Movie" if kind == "movie" else "Episode",
                    kind=kind,
                    title=title,
                    series_id=series_id,
                    series_name=series_name,
                    started_at=started_at,
                    duration_seconds=duration,
                    device=device,
                    runtime_seconds=runtime,
                    is_tiny=is_tiny,
                    is_autoplay=is_autoplay,
                    is_invalid=is_invalid,
                )
            )
            session.commit()

    def add_fact(self, title_key: str, *, tmdb_id: int, media_type: str = "movie") -> None:
        with self.session_factory() as session:
            session.add(
                LibraryFact(
                    title_key=title_key,
                    media_type=media_type,
                    tmdb_id=tmdb_id,
                    status="ok",
                    facts_json=json.dumps(
                        {
                            "schema": "vanguarr.v041.facts.v1",
                            "title_key": title_key,
                            "tmdb_id": tmdb_id,
                            "media_type": media_type,
                            "keywords": ["k"],
                            "genres": ["Action"],
                            "cast_top8": ["Actor"],
                            "directors": [],
                            "writers": [],
                            "creators": [],
                            "collection_id": None,
                            "collection_name": None,
                            "recommendations": [],
                            "vote_count": 10,
                            "vote_average": 7.0,
                            "overview": "",
                            "certifications": {},
                        }
                    ),
                )
            )
            session.commit()

    def write_profile(self, username: str, payload: dict) -> None:
        self.service.profile_store.write_payload(username, payload)

    def library(self, entry: tuple[str, int, str]) -> None:
        media_type, tmdb_id, title = entry
        self.add_library_item(
            f"item-{media_type}-{tmdb_id}",
            title=title,
            media_type=media_type,
            tmdb_id=tmdb_id,
        )

    def merged(self, **kwargs):
        return asyncio.run(self.service.get_merged_viewing(**kwargs))

    def access(self, usernames=None):
        return asyncio.run(viewing_merge.build_library_access(self.service, usernames))


def history_movie(item_id: str, *, name: str, played_at: str, played: bool = True, runtime: int = 7200) -> dict:
    return {
        "Id": item_id,
        "Name": name,
        "Type": "Movie",
        "RunTimeTicks": runtime * 10_000_000,
        "UserData": {"Played": played, "LastPlayedDate": played_at},
    }


def history_episode(
    item_id: str,
    *,
    name: str,
    series_id: str,
    series_name: str,
    played_at: str,
    runtime: int = 2820,
) -> dict:
    return {
        "Id": item_id,
        "Name": name,
        "Type": "Episode",
        "SeriesId": series_id,
        "SeriesName": series_name,
        "RunTimeTicks": runtime * 10_000_000,
        "UserData": {"Played": True, "LastPlayedDate": played_at},
    }


# ---------------------------------------------------------------------------
# Merged viewing record (contract section 3)


def test_session_events_carry_contract_fields_and_flag_rules(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_library_item(MOVIE_ITEM, title="The Matrix", tmdb_id=603)
    harness.add_library_item(SERIES_ID, title="Breaking Bad", media_type="tv", tmdb_id=1396)
    harness.add_session(source_key="pr:1", item_id=MOVIE_ITEM, started_at=datetime(2026, 12, 20, 20, 0, 0))
    harness.add_session(
        source_key="pr:2",
        item_id=EP_ITEM,
        kind="episode",
        title="Pilot",
        series_id=SERIES_ID,
        series_name="Breaking Bad",
        started_at=datetime(2026, 12, 21, 21, 0, 0),
        duration=2820,
        runtime=2820,
    )
    # A tiny session, an autoplay session and an active-session (fallback) row.
    harness.add_session(
        source_key="pr:3",
        item_id=MOVIE_ITEM,
        started_at=datetime(2026, 12, 19, 9, 0, 0),
        duration=30,
        is_tiny=True,
    )
    harness.add_session(
        source_key="pr:4",
        item_id=EP_ITEM,
        kind="episode",
        title="Cat's in the Bag",
        series_id=SERIES_ID,
        series_name="Breaking Bad",
        started_at=datetime(2026, 12, 21, 21, 40, 0),
        duration=2820,
        runtime=2820,
        is_autoplay=True,
    )
    harness.add_session(
        source_key="own:session-1:item@2026-12-22T10:00:00",
        item_id=MOVIE_OTHER,
        title="Unindexed Film",
        started_at=datetime(2026, 12, 22, 10, 0, 0),
        duration=3600,
        runtime=None,
        source="vanguarr",
        device="Laptop",
    )

    record = harness.merged(now=datetime(2026, 12, 31, 0, 0, 0), include_history=False)
    assert record["schema"] == VIEWING_SCHEMA
    assert record["generated_at"] == "2026-12-31T00:00:00Z"
    events = record["users"]["alice"]["events"]
    assert len(events) == 5
    assert [event["started_at"] for event in events] == sorted(event["started_at"] for event in events)

    matrix = next(event for event in events if event["event_id"] == "session:pr:1")
    assert matrix["media_type"] == "movie"
    assert matrix["title_key"] == "movie:603"
    assert matrix["episode_key"] is None
    assert matrix["started_at"] == "2026-12-20T20:00:00Z"
    assert matrix["ended_at"] == "2026-12-20T21:55:00Z"
    assert matrix["duration_seconds"] == 6900
    assert matrix["runtime_seconds"] == 7200
    assert matrix["finish_share"] == 0.958
    assert matrix["source"] == "playback_reporting"
    assert matrix["device"] == "Living Room TV"
    assert matrix["item_id"] == MOVIE_ITEM

    episode = next(event for event in events if event["event_id"] == "session:pr:2")
    assert episode["media_type"] == "tv"
    assert episode["title_key"] == "tv:1396"
    assert episode["episode_key"] == f"tv:1396:item:{EP_ITEM}"
    assert episode["finish_share"] == 1.0
    assert episode["series_name"] == "Breaking Bad"
    assert episode["series_id"] == SERIES_ID

    fallback = next(event for event in events if event["source"] == "active_session")
    assert fallback["title_key"] == "movie:slug:unindexed-film"
    assert fallback["finish_share"] is None
    assert fallback["runtime_seconds"] is None

    # Title aggregates count only real events: the tiny 30s row and the autoplay row are ignored.
    titles = record["users"]["alice"]["titles"]
    assert titles["movie:603"] == {
        "first_real_start": "2026-12-20T20:00:00Z",
        "last_real_start": "2026-12-20T20:00:00Z",
        "event_count": 1,
    }
    assert titles["tv:1396"]["event_count"] == 1
    assert titles["tv:1396"]["first_real_start"] == "2026-12-21T21:00:00Z"
    assert titles["movie:slug:unindexed-film"]["event_count"] == 1


def test_history_events_dedupe_24h_and_ignore_series_rows(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_library_item(MOVIE_ITEM, title="The Matrix", tmdb_id=603)
    harness.add_library_item(MOVIE_OTHER, title="Heat", tmdb_id=949)
    harness.add_library_item(SERIES_ID, title="Breaking Bad", media_type="tv", tmdb_id=1396)
    # Session for The Matrix ending 21:55 on 2026-12-20 (started 20:00, 6900s).
    harness.add_session(source_key="pr:1", item_id=MOVIE_ITEM, started_at=datetime(2026, 12, 20, 20, 0, 0))
    # Session for an episode on 2026-12-10 20:00.
    harness.add_session(
        source_key="pr:2",
        item_id=EP_ITEM,
        kind="episode",
        title="Pilot",
        series_id=SERIES_ID,
        series_name="Breaking Bad",
        started_at=datetime(2026, 12, 10, 20, 0, 0),
        duration=2820,
        runtime=2820,
    )
    harness.jf.history[ALICE_ID] = [
        # Same play as the session (history LastPlayedDate is the finish time, within 24h).
        history_movie(MOVIE_ITEM, name="The Matrix", played_at="2026-12-20T21:55:00.0000000Z"),
        # Pre-plugin play of Heat: wanted as a history event.
        history_movie(MOVIE_OTHER, name="Heat", played_at="2026-11-01T22:00:00.0000000Z"),
        # Episode watched 3 weeks before the session above: outside 24h so it is kept.
        history_episode(
            EP_ITEM_NOSESSION,
            name="Cat's in the Bag",
            series_id=SERIES_ID,
            series_name="Breaking Bad",
            played_at="2026-12-01T21:00:00.0000000Z",
        ),
        # A Series-level row, an unplayed row and a row without a date are ignored.
        {
            "Id": SERIES_ID,
            "Name": "Breaking Bad",
            "Type": "Series",
            "UserData": {"Played": True, "LastPlayedDate": "2026-12-20T22:00:00.0000000Z"},
        },
        history_movie(MOVIE_OTHER, name="Heat", played_at="2026-11-02T22:00:00.0000000Z", played=False),
        {"Id": MOVIE_ITEM, "Name": "The Matrix", "Type": "Movie", "UserData": {"Played": True, "LastPlayedDate": ""}},
    ]

    diagnostics: dict = {}
    record = harness.merged(now=datetime(2026, 12, 31, 0, 0, 0), diagnostics=diagnostics)
    events = record["users"]["alice"]["events"]
    history_events = [event for event in events if event["source"] == "jellyfin_history"]
    assert len(history_events) == 2
    assert diagnostics["history_duplicates"] == 1
    assert diagnostics["history_kept"] == 2
    assert diagnostics["history_skipped"] == 3

    heat = next(event for event in history_events if event["title_key"] == "movie:949")
    assert heat["event_id"] == "history:alice:bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:2026-11-01T22:00:00Z"
    assert heat["started_at"] == "2026-11-01T22:00:00Z"
    assert heat["finish_share"] == 1.0
    assert heat["duration_seconds"] is None
    assert heat["ended_at"] is None
    assert heat["device"] == ""
    assert heat["runtime_seconds"] == 7200
    assert heat["is_tiny"] is False and heat["is_autoplay"] is False and heat["is_invalid"] is False

    show_history = next(event for event in history_events if event["title_key"] == "tv:1396")
    assert show_history["episode_key"] == f"tv:1396:item:{EP_ITEM_NOSESSION}"
    assert show_history["series_name"] == "Breaking Bad"

    # No duplicate history event for The Matrix, but Heat's pre-plugin play now sets first_real_start.
    titles = record["users"]["alice"]["titles"]
    assert titles["movie:603"]["first_real_start"] == "2026-12-20T20:00:00Z"
    assert titles["movie:949"]["first_real_start"] == "2026-11-01T22:00:00Z"
    assert titles["tv:1396"]["event_count"] == 2
    assert titles["tv:1396"]["first_real_start"] == "2026-12-01T21:00:00Z"


def test_history_failures_keep_sessions_and_report_diagnostics(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_library_item(MOVIE_ITEM, title="The Matrix", tmdb_id=603)
    harness.add_session(source_key="pr:1", item_id=MOVIE_ITEM)
    harness.jf.fail_history.add(ALICE_ID)
    diagnostics: dict = {}
    record = harness.merged(diagnostics=diagnostics)
    assert len(record["users"]["alice"]["events"]) == 1
    assert diagnostics["history_errors"]

    # Without Jellyfin configured the history fetch is skipped entirely.
    bare = Harness(tmp_path / "bare", jellyfin_base_url=None, jellyfin_api_key=None)
    bare.add_library_item(MOVIE_ITEM, title="The Matrix", tmdb_id=603)
    bare.add_session(source_key="pr:1", item_id=MOVIE_ITEM)
    record = bare.merged()
    assert len(record["users"]["alice"]["events"]) == 1
    assert bare.jf.history_calls == []


def test_phantom_plays_never_become_events_or_mark_titles_watched(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_library_item(MOVIE_ITEM, title="The Matrix", tmdb_id=603)
    harness.add_library_item(MOVIE_OTHER, title="Heat", tmdb_id=949)
    harness.library(("tv", 999, "Trending Gelato Show"))
    harness.add_session(source_key="pr:1", item_id=MOVIE_ITEM)

    # Exact live shape: Gelato title returned with Played=true, PlayCount=0, LastPlayedDate=null,
    # and no session. Two users that never watched anything would otherwise get a "profile".
    phantom = {
        "Id": "eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee",
        "Name": "Trending Gelato Show",
        "Type": "Movie",
        "UserData": {"Played": True, "PlayCount": 0, "LastPlayedDate": None},
    }
    harness.jf.history[ALICE_ID] = [phantom]
    harness.jf.history[BOB_ID] = [dict(phantom, Id="ffffffff-ffff-ffff-ffff-ffffffffffff", Name="Heat")]

    diagnostics: dict = {}
    record = asyncio.run(
        viewing_merge.build_merged_viewing(
            harness.service, usernames=["alice", "bob"], diagnostics=diagnostics
        )
    )
    assert diagnostics["history_phantom"] == 2
    assert diagnostics["history_kept"] == 0
    assert diagnostics["history_skipped"] == 2
    # Only the real session exists; the phantom title is not a watched title for either user.
    assert [event["event_id"] for event in record["users"]["alice"]["events"]] == ["session:pr:1"]
    assert "movie:949" not in record["users"]["alice"]["titles"]
    assert record["users"].get("bob", {}).get("titles", {}) == {}
    assert "movie:949" not in record["users"].get("bob", {}).get("titles", {})

    # A played row WITH a play count and a date is still a real play (PlayCount alone is enough
    # to tell it apart from a phantom row when a date exists).
    harness.jf.history[BOB_ID] = [
        {
            "Id": MOVIE_OTHER,
            "Name": "Heat",
            "Type": "Movie",
            "UserData": {"Played": True, "PlayCount": 2, "LastPlayedDate": "2026-11-01T22:00:00Z"},
        }
    ]
    diagnostics = {}
    record = asyncio.run(
        viewing_merge.build_merged_viewing(
            harness.service, usernames=["alice", "bob"], diagnostics=diagnostics
        )
    )
    assert diagnostics["history_phantom"] == 1
    assert record["users"]["bob"]["titles"]["movie:949"]["first_real_start"] == "2026-11-01T22:00:00Z"

    # The judge export drops phantoms too (it is built from the merged record).
    export = asyncio.run(viewing_merge_no_export(harness))
    bob = next(user for user in export["users"] if user["username"] == "bob")
    assert [event["event_id"] for event in bob["viewing"]["events"]] == [
        "history:bob:bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:2026-11-01T22:00:00Z"
    ]


async def viewing_merge_no_export(harness):
    return await harness.service.get_judge_export(now=datetime(2026, 12, 31, 0, 0, 0))


def test_unresolved_episodes_never_become_their_own_title(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_library_item(SERIES_ID, title="Band of Brothers", media_type="tv", tmdb_id=1396)
    # Episode session whose show is not known yet (no series id, no series name): the episode
    # name must never turn into a 'tv:slug:...' title of its own.
    harness.add_session(
        source_key="pr:1",
        item_id=EP_ITEM,
        kind="episode",
        title="Band of Brothers S01E06",
        series_id="",
        series_name="",
        duration=3600,
        runtime=3600,
    )
    diagnostics: dict = {}
    record = asyncio.run(
        viewing_merge.build_merged_viewing(harness.service, diagnostics=diagnostics)
    )
    assert diagnostics["unresolved_episodes"] == 1
    assert record["users"] == {}
    assert "tv:slug:band-of-brothers-s01e06" not in json.dumps(record)

    # Once the item details arrive (series id + name), the same episode joins its show.
    with harness.session_factory() as session:
        row = session.scalar(select(PlaybackSession).where(PlaybackSession.source_key == "pr:1"))
        row.series_id = SERIES_ID
        row.series_name = "Band of Brothers"
        session.commit()
    diagnostics = {}
    record = asyncio.run(
        viewing_merge.build_merged_viewing(harness.service, diagnostics=diagnostics)
    )
    assert diagnostics["unresolved_episodes"] == 0
    event = record["users"]["alice"]["events"][0]
    assert event["title_key"] == "tv:1396"
    assert event["episode_key"] == f"tv:1396:item:{EP_ITEM}"

    # A series name without a library row still gives a show key (never the episode name).
    harness2 = Harness(tmp_path / "slug")
    harness2.add_session(
        source_key="pr:2",
        item_id=EP_ITEM,
        kind="episode",
        title="Band of Brothers S01E06",
        series_id="",
        series_name="Band of Brothers",
        duration=3600,
        runtime=3600,
    )
    record2 = asyncio.run(viewing_merge.build_merged_viewing(harness2.service))
    assert record2["users"]["alice"]["events"][0]["title_key"] == "tv:slug:band-of-brothers"

    # History episodes without any series identity are skipped as unresolved too.
    harness3 = Harness(tmp_path / "history")
    harness3.jf.history[ALICE_ID] = [
        {
            "Id": EP_ITEM_NOSESSION,
            "Name": "Orphan Episode",
            "Type": "Episode",
            "UserData": {"Played": True, "PlayCount": 1, "LastPlayedDate": "2026-12-01T21:00:00Z"},
        }
    ]
    diagnostics = {}
    record3 = asyncio.run(
        viewing_merge.build_merged_viewing(
            harness3.service, usernames=["alice"], diagnostics=diagnostics
        )
    )
    assert diagnostics["unresolved_episodes"] == 0
    assert diagnostics["history_skipped"] == 1
    assert record3["users"].get("alice", {}).get("events", []) == []


# ---------------------------------------------------------------------------
# Library access, hard blocks, recipe input, judge export


def test_library_access_is_per_user_and_fails_closed_when_unreadable(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_library_item(MOVIE_ITEM, title="The Matrix", tmdb_id=603)
    harness.add_library_item(MOVIE_OTHER, title="Heat", tmdb_id=949)
    harness.add_library_item(SERIES_ID, title="Breaking Bad", media_type="tv", tmdb_id=1396)
    harness.jf.user_items[ALICE_ID] = [MOVIE_ITEM, SERIES_ID, "unknown-item-id"]
    harness.jf.user_items[BOB_ID] = [MOVIE_ITEM]

    access = harness.access(["alice", "bob", "carol"])
    assert access["alice"] == ["movie:603", "tv:1396"]
    assert access["bob"] == ["movie:603"]
    assert access["carol"] == []  # no Jellyfin user: policy unreadable, fail closed

    harness.jf.fail_access.add(BOB_ID)
    diagnostics: dict = {}
    access = asyncio.run(
        viewing_merge.build_library_access(harness.service, ["bob"], diagnostics=diagnostics)
    )
    assert access["bob"] == []
    assert diagnostics["access_errors"]

    harness.jf.fail_users = True
    assert harness.access(["alice"]) == {"alice": []}


def test_blocked_title_keys_cover_profile_blocks_and_global_exclusions(tmp_path) -> None:
    harness = Harness(tmp_path, global_exclusions="No Horror,No Reality TV")
    harness.add_library_item(MOVIE_ITEM, title="The Matrix", tmdb_id=603, genres=["Action"])
    harness.add_library_item(MOVIE_OTHER, title="Heat", tmdb_id=949, genres=["Crime"])
    harness.add_library_item("movie-horror", title="The Thing", tmdb_id=1091, genres=["Horror"])
    harness.add_library_item("tv-reality", title="Reality Show", media_type="tv", tmdb_id=555, genres=["Reality TV"])
    harness.write_profile("alice", {"username": "alice", "blocked_titles": ["Heat"]})

    blocked = viewing_merge.build_blocked_title_keys(harness.service, "alice")
    assert blocked == ["movie:1091", "movie:949", "tv:555"]
    assert viewing_merge.build_blocked_title_keys(harness.service, "bob") == ["movie:1091", "tv:555"]


def test_recipe_input_section5_shape(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_library_item(MOVIE_ITEM, title="The Matrix", tmdb_id=603)
    harness.add_library_item(MOVIE_OTHER, title="Heat", tmdb_id=949)
    harness.add_fact("movie:603", tmdb_id=603)
    harness.add_session(source_key="pr:1", username="alice", item_id=MOVIE_ITEM)
    harness.add_session(source_key="pr:2", username="bob", item_id=MOVIE_OTHER)
    harness.jf.user_items[ALICE_ID] = [MOVIE_ITEM]

    recipe_input = asyncio.run(harness.service.get_recipe_input("alice", include_history=False))
    assert recipe_input["username"] == "alice"
    assert recipe_input["cutoff_at"] is None
    # Sorted by media type then title ("Heat" before "The Matrix").
    assert [entry["title_key"] for entry in recipe_input["library_titles"]] == ["movie:949", "movie:603"]
    assert recipe_input["allowed_title_keys"] == ["movie:603"]
    assert recipe_input["blocked_title_keys"] == []
    assert recipe_input["viewing"]["events"][0]["event_id"] == "session:pr:1"
    assert set(recipe_input["household"]) == {"bob"}
    assert recipe_input["household"]["bob"]["events"][0]["event_id"] == "session:pr:2"
    assert set(recipe_input["tmdb_facts"]) == {"movie:603"}
    assert recipe_input["hearts"] == []


def test_judge_export_writes_local_json_outside_the_repo(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_library_item(MOVIE_ITEM, title="The Matrix", tmdb_id=603)
    harness.add_library_item(MOVIE_OTHER, title="Heat", tmdb_id=949)
    harness.add_fact("movie:603", tmdb_id=603)
    harness.add_session(source_key="pr:1", username="alice", item_id=MOVIE_ITEM)
    harness.jf.history[ALICE_ID] = [
        history_movie(MOVIE_OTHER, name="Heat", played_at="2026-11-01T22:00:00Z")
    ]
    harness.jf.user_items[ALICE_ID] = [MOVIE_ITEM]
    harness.jf.user_items[BOB_ID] = [MOVIE_ITEM, MOVIE_OTHER]

    output = tmp_path / "out" / "v041-judge-export.json"
    result = asyncio.run(
        v041_export.write_judge_export(harness.service, output, now=datetime(2026, 12, 31, 0, 0, 0))
    )
    assert result["path"] == str(output)
    assert result["schema"] == JUDGE_EXPORT_SCHEMA
    assert result["library_titles"] == 2
    assert result["tmdb_facts"] == 1
    assert output.exists()

    export = json.loads(output.read_text())
    assert export["schema"] == JUDGE_EXPORT_SCHEMA
    assert export["generated_at"] == "2026-12-31T00:00:00Z"
    assert len(export["library_titles"]) == 2
    alice = next(user for user in export["users"] if user["username"] == "alice")
    assert alice["allowed_title_keys"] == ["movie:603"]
    assert alice["blocked_title_keys"] == []
    assert alice["hearts"] == []
    event_ids = [event["event_id"] for event in alice["viewing"]["events"]]
    assert "session:pr:1" in event_ids
    assert any(event_id.startswith("history:alice:") for event_id in event_ids)
    assert set(export["household_viewing"]) >= {"alice", "bob"}
    assert "movie:603" in export["tmdb_facts"]

    # The default path lives in DATA_DIR, never inside the repository.
    default_result = asyncio.run(
        v041_export.write_judge_export(
            harness.service, None, now=datetime(2026, 12, 31, 0, 0, 0), include_history=False
        )
    )
    assert default_result["path"] == str(tmp_path / "data" / "v041-judge-export.json")


# ---------------------------------------------------------------------------
# Jellyfin client helpers used by the merged record and access sets


def test_jellyfin_client_played_history_full_pages_and_guards_partial(tmp_path) -> None:
    pages = [
        {"Items": [{"Id": "1"}, {"Id": "2"}], "TotalRecordCount": 3},
        {"Items": [{"Id": "3"}], "TotalRecordCount": 3},
    ]
    calls: list[dict] = []

    async def fake_page(params):
        calls.append(dict(params))
        return pages[len(calls) - 1]

    client = JellyfinClient(
        Settings(jellyfin_base_url="http://jellyfin.test", jellyfin_api_key="test-key")
    )
    client._request_history_page = fake_page  # type: ignore[method-assign]
    items = asyncio.run(client.get_played_history_full("alice-id"))
    assert [item["Id"] for item in items] == ["1", "2", "3"]
    assert calls[0]["includeItemTypes"] == "Movie,Episode"
    assert calls[0]["filters"] == "IsPlayed"
    assert calls[0]["collapseBoxSetItems"] == "false"
    assert calls[1]["startIndex"] == 2

    # A page loop that ends before TotalRecordCount must raise, never look complete.
    async def short_page(params):
        return {"Items": [], "TotalRecordCount": 5}

    client._request_history_page = short_page  # type: ignore[method-assign]
    try:
        asyncio.run(client.get_played_history_full("alice-id"))
    except ExternalServiceError as exc:
        assert "TotalRecordCount" in str(exc)
    else:  # pragma: no cover - partial history is not acceptable
        raise AssertionError("partial history should raise")


def test_jellyfin_client_user_library_item_ids_pages_with_user_policy(tmp_path) -> None:
    calls: list[dict] = []

    async def fake_request(self, method, path, *, params=None, json_body=None, headers=None, timeout=None):
        calls.append({"method": method, "path": path, "params": dict(params or {})})
        if params.get("startIndex") == 0:
            return {"Items": [{"Id": f"a{index}"} for index in range(500)], "TotalRecordCount": 501}
        return {"Items": [{"Id": "a500"}], "TotalRecordCount": 501}

    client = JellyfinClient(
        Settings(jellyfin_base_url="http://jellyfin.test", jellyfin_api_key="test-key")
    )
    JellyfinClient._request = fake_request  # type: ignore[method-assign]
    try:
        ids = asyncio.run(client.get_user_library_item_ids("alice-id"))
    finally:
        del JellyfinClient._request
    assert len(ids) == 501
    assert calls[0]["path"] == "/Items"
    assert calls[0]["params"]["userId"] == "alice-id"
    assert calls[0]["params"]["includeItemTypes"] == "Movie,Series"
    assert calls[0]["params"]["collapseBoxSetItems"] == "false"
    assert calls[0]["params"]["enableImages"] == "false"
    assert calls[0]["params"]["enableUserData"] == "false"
    assert calls[1]["params"]["startIndex"] == 500


def test_library_access_reads_at_most_three_people_at_a_time(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_library_item(MOVIE_ITEM, title="The Matrix", tmdb_id=603)
    names = [f"user{index}" for index in range(7)]
    harness.jf.users = [
        {"Id": f"user-id-{index}", "Name": name, "Policy": {}}
        for index, name in enumerate(names)
    ]
    harness.jf.user_items = {
        f"user-id-{index}": [MOVIE_ITEM] for index in range(len(names))
    }
    original = harness.jf.get_user_library_item_ids
    active = 0
    peak = 0

    async def tracked(user_id: str):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        try:
            await asyncio.sleep(0.02)
            return await original(user_id)
        finally:
            active -= 1

    harness.jf.get_user_library_item_ids = tracked  # type: ignore[method-assign]
    access = asyncio.run(viewing_merge.build_library_access(harness.service, names))
    assert peak == viewing_merge.ACCESS_MAX_CONCURRENT_USERS == 3
    assert list(access) == names
    assert all(access[name] == ["movie:603"] for name in names)
