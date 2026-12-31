"""BLOCKER 8: resolved TMDb ids survive library sync; the first fill is a one-time milestone."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime
from types import SimpleNamespace
from typing import Any

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from test_v041_lists import ALICE_ID, BOB_ID, MOVIE_OWNED, Harness, fake_scorer

from app.core import v041_lists, viewing_merge
from app.core.background_runner import BackgroundEngineRunner
from app.core.db import Base
from app.core.models import LibraryFact, LibraryMedia, PlaybackSession, SuggestedMedia, V041State
from app.core.services import VanguarrService
from app.core.settings import Settings

FIRST_FILL_KEY = "first_fill_complete_at"


def _sync_item(
    item_id: str,
    title: str,
    *,
    provider_ids: dict[str, str],
    overview: str = "A film overview.",
    date_created: str = "2024-05-01T12:00:00.0000000Z",
) -> dict[str, Any]:
    return {
        "Id": item_id,
        "Name": title,
        "SortName": title,
        "Type": "Movie",
        "Overview": overview,
        "Genres": ["Sci-Fi"],
        "CommunityRating": 8.1,
        "ProviderIds": provider_ids,
        "PremiereDate": "2016-11-11T00:00:00.0000000Z",
        "ProductionYear": 2016,
        "DateCreated": date_created,
        "Path": f"/media/movies/{title}.mkv",
    }


def test_library_sync_keeps_a_resolved_tmdb_id_and_drops_it_when_imdb_changes(tmp_path) -> None:
    engine = create_engine(
        f"sqlite:///{tmp_path / 'blocker8.db'}", connect_args={"check_same_thread": False}
    )
    session_factory = sessionmaker(bind=engine, autoflush=False, autocommit=False, expire_on_commit=False)
    Base.metadata.create_all(bind=engine)

    # A row whose TMDb id was resolved by library_facts from its IMDb id (IMDb-only in Jellyfin).
    with session_factory() as session:
        session.add(
            LibraryMedia(
                source_provider="jellyfin",
                media_server_id="imdb-only-1",
                media_type="movie",
                title="Arrival",
                sort_title="arrival",
                overview="Old overview.",
                production_year=2016,
                release_date="2016-11-11T00:00:00.0000000Z",
                community_rating=8.1,
                genres_json=json.dumps(["Sci-Fi"]),
                state="available",
                tmdb_id=329865,
                imdb_id="tt2543164",
                content_fingerprint="old-fingerprint",
                payload_json=json.dumps({"Name": "Arrival"}),
            )
        )
        session.commit()

    current_items: list[dict[str, Any]] = []

    class FakeMediaServer:
        async def list_users(self):
            return []

    class FakeJellyfinClient:
        async def get_library_folders(self):
            return []

        async def get_library_items(self, parent_id=None):
            return [dict(item) for item in current_items]

    settings = Settings(
        data_dir=tmp_path / "data",
        profiles_dir=tmp_path / "profiles",
        logs_dir=tmp_path / "logs",
        log_file=tmp_path / "logs" / "vanguarr.log",
        suggestions_enabled=False,
    )
    service = VanguarrService(
        settings=settings,
        media_server=FakeMediaServer(),
        seer=SimpleNamespace(),
        tmdb=SimpleNamespace(enabled=False),
        llm=SimpleNamespace(),
        session_factory=session_factory,
    )
    service._jellyfin_client = lambda: FakeJellyfinClient()  # type: ignore[method-assign]

    def row_state() -> tuple[int | None, str | None]:
        with session_factory() as session:
            row = session.scalar(select(LibraryMedia).where(LibraryMedia.media_server_id == "imdb-only-1"))
            return row.tmdb_id, row.imdb_id

    # Sync rewrite with the same IMDb id and no TMDb id in the Jellyfin payload: id kept.
    current_items[:] = [
        _sync_item("imdb-only-1", "Arrival", provider_ids={"Imdb": "tt2543164"}, overview="New overview.")
    ]
    result = asyncio.run(service.run_library_sync())
    assert result["status"] == "success"
    assert result["updated"] == 1
    assert row_state() == (329865, "tt2543164")

    # A changed IMDb id drops the resolved TMDb id so it is resolved again.
    current_items[:] = [
        _sync_item(
            "imdb-only-1",
            "Arrival",
            provider_ids={"Imdb": "tt9999999"},
            overview="Newer overview.",
        )
    ]
    result = asyncio.run(service.run_library_sync())
    assert result["updated"] == 1
    assert row_state() == (None, "tt9999999")

    # A TMDb id in the Jellyfin payload always wins.
    current_items[:] = [
        _sync_item(
            "imdb-only-1",
            "Arrival",
            provider_ids={"Imdb": "tt9999999", "Tmdb": "777"},
            overview="Newest overview.",
        )
    ]
    result = asyncio.run(service.run_library_sync())
    assert result["updated"] == 1
    assert row_state() == (777, "tt9999999")


def test_first_fill_is_a_one_time_milestone_and_the_recipe_stays_active(tmp_path, monkeypatch) -> None:
    harness = Harness(tmp_path)
    # TMDb configured: pending facts are meaningful (without TMDb the fill no longer waits).
    harness.service.tmdb.enabled = True
    # Give the library title a library rating so a limited account keeps it.
    harness.add_library_item(MOVIE_OWNED, title="The Matrix", tmdb_id=603, imdb_id="tt0133093")
    with harness.session_factory() as session:
        row = session.scalar(select(LibraryMedia).where(LibraryMedia.media_server_id == MOVIE_OWNED))
        row.payload_json = json.dumps({"Name": "The Matrix", "OfficialRating": "PG"})
        session.commit()
    harness.jf.user_items[ALICE_ID] = [MOVIE_OWNED]
    harness.add_session(source_key="pr:1", username="alice", item_id=MOVIE_OWNED)
    harness.complete_fill()

    # Existing install whose fill is done today: the first check derives and stores the date.
    derived = v041_lists.fill_status(harness.service, now=datetime(2026, 12, 31, 8, 33, 0))
    assert derived["complete"] is True
    assert derived["completed_at"] == "2026-12-31T08:33:00Z"
    with harness.session_factory() as session:
        stored = session.get(V041State, FIRST_FILL_KEY)
        assert stored is not None and stored.value == "2026-12-31T08:33:00Z"

    # Now the gaps: a new title without facts, a stale fact, a new session without details, and
    # a rewritten IMDb-only library row that keeps its resolved TMDb id.
    harness.add_library_item("new-title", title="New Movie", tmdb_id=700)
    with harness.session_factory() as session:
        stale = session.scalar(select(LibraryFact).where(LibraryFact.title_key == "movie:603"))
        stale.refresh_after = datetime(2020, 1, 1)
        rewritten = session.scalar(select(LibraryMedia).where(LibraryMedia.media_server_id == MOVIE_OWNED))
        rewritten.payload_json = json.dumps({"Name": "The Matrix", "OfficialRating": "PG", "DateCreated": "2024-01-01T00:00:00Z"})
        rewritten.content_fingerprint = "rewritten"
        session.commit()
    assert rewritten.tmdb_id == 603  # the resolved TMDb id survived the sync-style rewrite
    harness.add_session(source_key="pr:new", username="alice", item_id="new-title", runtime_seconds=None)

    later = datetime(2026, 12, 31, 12, 0, 0)
    status = v041_lists.fill_status(harness.service, now=later)
    assert status["complete"] is True
    assert status["completed_at"] == "2026-12-31T08:33:00Z"  # the milestone date never moves
    assert status["facts_pending"] >= 2  # the new title and the stale fact
    assert status["details_pending"] >= 1  # the new session without details

    # The recipe stays active: the list refresh runs with what is known, and the old writers
    # stay out (run_suggested_for_you / direct _refresh_user_suggestions route to the recipe).
    assert v041_lists.recipe_owns_lists(harness.service) is True
    scorer = fake_scorer({"movie": [{"title_key": "movie:603", "title": "The Matrix", "score": 1.0, "rank": 1}]})
    monkeypatch.setattr(v041_lists, "_default_scorer", lambda: scorer)

    async def legacy_must_not_run(*args, **kwargs):
        raise AssertionError("the legacy writer must stay out once the first fill is done")

    harness.service.seer = SimpleNamespace(discover_candidates=legacy_must_not_run)
    result = asyncio.run(harness.service.run_suggested_for_you("alice"))
    assert result["status"] == "success"
    assert len(scorer.calls) == 1
    result = asyncio.run(
        harness.service._refresh_user_suggestions({"Id": ALICE_ID, "Name": "alice", "Policy": {}})
    )
    assert result["status"] == "success"
    assert len(scorer.calls) == 2
    with harness.session_factory() as session:
        rows = list(session.scalars(select(SuggestedMedia).where(SuggestedMedia.username == "alice")))
    assert rows and json.loads(rows[0].payload_json)["scoring_version"] == "v041_recipe"

    # Limited accounts still fail closed on the unknown-rated new title.
    harness.jf.users[0]["Policy"] = {"MaxParentalRating": 13}
    access = asyncio.run(viewing_merge.build_library_access(harness.service, ["alice"]))
    assert access["alice"] == ["movie:603"]  # PG allowed, the unrated new title is not


def test_library_sync_added_titles_kick_a_facts_pass(tmp_path) -> None:
    runner = BackgroundEngineRunner(SimpleNamespace(tmdb=SimpleNamespace(enabled=True)))
    launches: list[tuple[str, str]] = []

    def fake_launch_library_facts(*, source: str = "manual"):
        launches.append(("library_facts", source))
        return True, "queued"

    runner.launch_library_facts = fake_launch_library_facts  # type: ignore[method-assign]

    runner._kick_library_facts_after_sync({"added": 0})
    assert launches == []
    runner._kick_library_facts_after_sync({"added": 3})
    assert launches == [("library_facts", "library_sync")]
    launches.clear()
    runner.service.tmdb = SimpleNamespace(enabled=False)
    runner._kick_library_facts_after_sync({"added": 3})
    assert launches == []
