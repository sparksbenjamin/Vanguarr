from __future__ import annotations

import asyncio
import json
from datetime import datetime
from types import SimpleNamespace

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.core import viewing_merge, viewing_record
from app.core.db import Base
from app.core.models import LibraryMedia, PlaybackSession
from app.core.services import VanguarrService
from app.core.settings import Settings
from app.core.v041_replay import evaluate_v041_replay
from app.core.v041_scoring import RecipeIndex, _profile_weights, _title_like_flags

ALICE_ID = "66456a3a-4cd3-46e3-83ce-254e99d4b09a"
MATRIX_ID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"


class FakeJellyfin:
    def __init__(self) -> None:
        self.history: list[dict] = []
        self.item_ids: list[str] = []

    async def list_users(self):
        return [{"Id": ALICE_ID, "Name": "alice"}]

    async def get_played_history_full(self, user_id: str):
        return list(self.history)

    async def get_user_library_item_ids(self, user_id: str):
        return list(self.item_ids)

    async def get_favorite_items(self, user_id: str, limit=None):
        return []


class Harness:
    def __init__(self, tmp_path) -> None:
        tmp_path.mkdir(parents=True, exist_ok=True)
        self.settings = Settings(
            data_dir=tmp_path / "data",
            profiles_dir=tmp_path / "profiles",
            logs_dir=tmp_path / "logs",
            log_file=tmp_path / "logs" / "vanguarr.log",
            timezone="UTC",
            jellyfin_base_url="http://jellyfin.test",
            jellyfin_api_key="test-key",
        )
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
        item_id: str = MATRIX_ID,
        *,
        title: str = "The Matrix",
        tmdb_id: int = 603,
        media_type: str = "movie",
    ) -> None:
        with self.session_factory() as session:
            session.add(
                LibraryMedia(
                    source_provider="jellyfin",
                    media_server_id=item_id,
                    media_type=media_type,
                    title=title,
                    sort_title=title.casefold(),
                    genres_json='["Action"]',
                    state="available",
                    tmdb_id=tmdb_id,
                    payload_json=json.dumps({"Id": item_id, "Name": title, "Type": "Movie"}),
                )
            )
            session.commit()
        if item_id not in self.jf.item_ids:
            self.jf.item_ids.append(item_id)

    def add_session(
        self,
        source_key: str,
        *,
        item_id: str = MATRIX_ID,
        username: str = "alice",
        title: str = "The Matrix",
        started_at: datetime,
        duration_seconds: int,
        runtime_seconds: int = 7200,
        kind: str = "movie",
    ) -> None:
        with self.session_factory() as session:
            session.add(
                PlaybackSession(
                    source="playback_reporting",
                    source_key=source_key,
                    username=username,
                    item_id=item_id,
                    item_type="Movie" if kind == "movie" else "Episode",
                    kind=kind,
                    title=title,
                    started_at=started_at,
                    duration_seconds=duration_seconds,
                    runtime_seconds=runtime_seconds,
                    device="Living Room TV",
                )
            )
            session.commit()

    def merged(self, *, now: datetime = datetime(2026, 12, 31, 0, 0, 0), diagnostics: dict | None = None):
        return asyncio.run(
            viewing_merge.build_merged_viewing(
                self.service,
                usernames=["alice"],
                now=now,
                diagnostics=diagnostics,
            )
        )

    def viewing(self, *, now: datetime = datetime(2026, 12, 31, 0, 0, 0)):
        return viewing_record.build_viewing_record(self.service, "alice", now=now)


def _event(
    event_id: str,
    title_key: str,
    started_at: str,
    share: float | None,
    *,
    media_type: str = "movie",
    source: str = "playback_reporting",
    episode_key: str | None = None,
) -> dict:
    return {
        "event_id": event_id,
        "media_type": media_type,
        "title_key": title_key,
        "episode_key": episode_key,
        "started_at": started_at,
        "finish_share": share,
        "source": source,
        "is_tiny": False,
        "is_autoplay": False,
        "is_invalid": False,
    }


def _title(key: str, tmdb_id: int, title: str) -> dict:
    return {
        "title_key": key,
        "media_type": "movie",
        "tmdb_id": tmdb_id,
        "title": title,
        "genres": ["Action"],
        "overview": "A film.",
        "library_added_at": "2020-01-01T00:00:00Z",
        "available": True,
        "on_demand": False,
    }


def test_two_sittings_of_45_and_50_percent_count_as_finished_in_recipe_record_and_judge(
    tmp_path,
) -> None:
    harness = Harness(tmp_path)
    harness.add_library_item()
    harness.add_session(
        "pr:1",
        started_at=datetime(2026, 12, 20, 20, 0, 0),
        duration_seconds=3240,  # 45%
    )
    harness.add_session(
        "pr:2",
        started_at=datetime(2026, 12, 21, 20, 0, 0),
        duration_seconds=3600,  # 50%
    )
    record = harness.merged()
    events = record["users"]["alice"]["events"]
    assert [event["finish_share"] for event in events] == [0.45, 0.5]

    likes, _starts = _title_like_flags(events, {"movie:603": "movie"})
    assert likes["movie:603"] is True

    index = RecipeIndex([_title("movie:603", 603, "The Matrix")], {})
    weights, _mood, watched = _profile_weights(
        index,
        events,
        cutoff_ts=None,
        reference_ts=datetime(2026, 12, 31, 0, 0, 0).timestamp(),
    )
    assert watched == 1
    assert weights[0] > 0.0

    viewing = harness.viewing()
    matrix = {item["title"]: item for item in viewing["people"]["alice"]["titles"]}["The Matrix"]
    assert matrix["share_finished"] == 0.95
    assert matrix["status"] == "finished"
    assert matrix["rewatches"] == 0

    # The day-by-day judge admits the split-sitting film as a target.
    library = [_title(f"movie:{number}", number, f"Filler {number}") for number in range(1000, 1060)]
    library.append(_title("movie:603", 603, "The Matrix"))
    judge_events = [
        _event("s1", "movie:1", "2026-12-01T20:00:00Z", 0.9),
        _event("s2", "movie:2", "2026-12-02T20:00:00Z", 0.9),
        _event("s3", "movie:3", "2026-12-03T20:00:00Z", 0.9),
        _event("t1", "movie:603", "2026-12-20T20:00:00Z", 0.45),
        _event("t2", "movie:603", "2026-12-21T20:00:00Z", 0.5),
    ]
    seen_library = library + [
        _title("movie:1", 1, "Seen One"),
        _title("movie:2", 2, "Seen Two"),
        _title("movie:3", 3, "Seen Three"),
    ]
    export = {
        "schema": "vanguarr.v041.judge_export.v1",
        "generated_at": "2026-12-31T00:00:00Z",
        "library_titles": seen_library,
        "users": [
            {
                "username": "alice",
                "allowed_title_keys": None,
                "blocked_title_keys": [],
                "hearts": [],
                "viewing": {"events": judge_events, "titles": {}},
            }
        ],
        "household_viewing": {},
        "tmdb_facts": {},
    }
    report = evaluate_v041_replay(export, bootstrap_samples=20, include_targets=True)
    target_rows = [row for row in report["targets"] if row["title_key"] == "movie:603"]
    assert len(target_rows) == 1
    assert target_rows[0]["candidate_count"] >= 50


def test_short_session_with_jellyfin_played_proof_is_finished_everywhere(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_library_item()
    harness.add_session(
        "pr:1",
        started_at=datetime(2026, 12, 20, 20, 0, 0),
        duration_seconds=1440,  # 20%
    )
    harness.jf.history = [
        {
            "Id": MATRIX_ID,
            "Name": "The Matrix",
            "Type": "Movie",
            "UserData": {
                "Played": True,
                "PlayCount": 1,
                "LastPlayedDate": "2026-12-20T20:24:00Z",
            },
        }
    ]
    diagnostics: dict = {}
    record = harness.merged(diagnostics=diagnostics)
    events = record["users"]["alice"]["events"]
    assert diagnostics["history_duplicates"] == 1
    assert len(events) == 1
    assert events[0]["finish_share"] == 1.0

    likes, _starts = _title_like_flags(events, {"movie:603": "movie"})
    assert likes["movie:603"] is True
    index = RecipeIndex([_title("movie:603", 603, "The Matrix")], {})
    weights, _mood, _watched = _profile_weights(
        index,
        events,
        cutoff_ts=None,
        reference_ts=datetime(2026, 12, 31, 0, 0, 0).timestamp(),
    )
    assert weights[0] > 0.0

    export = asyncio.run(
        harness.service.get_judge_export(now=datetime(2026, 12, 31, 0, 0, 0))
    )
    exported = next(user for user in export["users"] if user["username"] == "alice")
    assert [event["finish_share"] for event in exported["viewing"]["events"]] == [1.0]


def test_real_drop_at_20_percent_without_played_proof_stays_negative(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_library_item()
    harness.add_session(
        "pr:1",
        started_at=datetime(2026, 12, 20, 20, 0, 0),
        duration_seconds=1440,  # 20%
    )
    harness.jf.history = []
    record = harness.merged(now=datetime(2027, 2, 20, 12, 0, 0))
    events = record["users"]["alice"]["events"]
    assert events[0]["finish_share"] == 0.2

    likes, _starts = _title_like_flags(events, {"movie:603": "movie"})
    assert likes["movie:603"] is False
    index = RecipeIndex([_title("movie:603", 603, "The Matrix")], {})
    weights, _mood, _watched = _profile_weights(
        index,
        events,
        cutoff_ts=None,
        reference_ts=datetime(2027, 2, 20, 12, 0, 0).timestamp(),
    )
    assert weights[0] < 0.0

    viewing = harness.viewing(now=datetime(2027, 2, 20, 12, 0, 0))
    matrix = {item["title"]: item for item in viewing["people"]["alice"]["titles"]}["The Matrix"]
    assert matrix["share_finished"] == 0.2
    assert matrix["status"] == "dropped"
