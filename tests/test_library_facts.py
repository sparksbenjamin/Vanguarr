import asyncio
import json
from datetime import datetime, timedelta
from types import SimpleNamespace

from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from app.api.base import ExternalServiceError
from app.api.tmdb import TMDbClient
from app.core import library_facts
from app.core.db import Base
from app.core.models import LibraryFact, LibraryMedia, TaskRun
from app.core.services import VanguarrService
from app.core.settings import Settings
from app.core.v041_contract import (
    FACTS_SCHEMA,
    v041_episode_key,
    v041_parse_timestamp,
    v041_slug,
    v041_timestamp,
    v041_title_key,
)


class FakeTMDb:
    def __init__(self) -> None:
        self.enabled = True
        self.payloads: dict[tuple[str, int], dict] = {}
        self.find_results: dict[tuple[str, str], int | None] = {}
        self.payload_calls: list[tuple[str, int]] = []
        self.find_calls: list[tuple[str, str]] = []
        self.payload_error: Exception | None = None
        self.payload_errors: dict[tuple[str, int], Exception] = {}
        self.find_error: Exception | None = None

    async def get_facts_payload(self, media_type: str, tmdb_id: int) -> dict:
        self.payload_calls.append((media_type, int(tmdb_id)))
        error = self.payload_errors.get((media_type, int(tmdb_id))) or self.payload_error
        if error is not None:
            raise error
        payload = self.payloads.get((media_type, int(tmdb_id)))
        if payload is None:
            raise ExternalServiceError("TMDb returned HTTP 404: Not Found")
        return payload

    async def find_tmdb_id_by_imdb(self, imdb_id: str, media_type: str) -> int | None:
        self.find_calls.append((media_type, imdb_id))
        if self.find_error is not None:
            raise self.find_error
        return self.find_results.get((media_type, imdb_id))


def movie_payload(**overrides) -> dict:
    payload = {
        "id": 603,
        "title": "The Matrix",
        "overview": "A computer hacker learns the truth.",
        "vote_count": 25000,
        "vote_average": 8.2,
        "genres": [{"id": 28, "name": "Action"}, {"id": 878, "name": "Science Fiction"}],
        "keywords": {
            "keywords": [
                {"id": 1, "name": "artificial intelligence"},
                {"id": 2, "name": "virtual reality"},
                {"id": 3, "name": "chosen one"},
            ]
        },
        "credits": {
            "cast": [{"name": f"Actor {index}"} for index in range(1, 11)],
            "crew": [
                {"name": "Lana Wachowski", "job": "Director"},
                {"name": "Lilly Wachowski", "job": "Director"},
                {"name": "Lana Wachowski", "job": "Writer"},
                {"name": "David Mitchell", "job": "Screenplay"},
                {"name": "Bob Producer", "job": "Producer"},
            ],
        },
        "belongs_to_collection": {"id": 2344, "name": "The Matrix Collection"},
        "recommendations": {
            "results": [
                {"id": 604, "media_type": "movie", "title": "The Matrix Reloaded"},
                {"id": 605, "media_type": "movie", "title": "The Matrix Revolutions"},
                {"id": 603, "media_type": "movie", "title": "The Matrix"},
                {"id": 1396, "media_type": "tv", "title": "Breaking Bad"},
                {"id": 604, "media_type": "movie", "title": "Duplicate"},
            ]
        },
    }
    payload.update(overrides)
    return payload


def tv_payload(**overrides) -> dict:
    payload = {
        "id": 1396,
        "name": "Breaking Bad",
        "overview": "A chemistry teacher turns to crime.",
        "vote_count": 9000,
        "vote_average": 8.9,
        "genres": [{"id": 18, "name": "Drama"}],
        "keywords": {"results": [{"id": 4, "name": "drug dealing"}]},
        "aggregate_credits": {
            "cast": [{"name": "Bryan Cranston"}, {"name": "Aaron Paul"}],
            "crew": [
                {"name": "Vince Gilligan", "jobs": [{"job": "Writer"}, {"job": "Creator"}]},
                {"name": "Peter Gould", "jobs": [{"job": "Writer"}]},
            ],
        },
        "created_by": [{"name": "Vince Gilligan"}],
        "recommendations": {"results": [{"id": 60059, "media_type": "tv"}]},
    }
    payload.update(overrides)
    return payload


class Harness:
    def __init__(self, tmp_path, **overrides) -> None:
        tmp_path.mkdir(parents=True, exist_ok=True)
        values = {
            "data_dir": tmp_path / "data",
            "profiles_dir": tmp_path / "profiles",
            "logs_dir": tmp_path / "logs",
            "log_file": tmp_path / "logs" / "vanguarr.log",
            "timezone": "America/New_York",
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
        self.tmdb = FakeTMDb()
        self.service = VanguarrService(
            settings=self.settings,
            media_server=SimpleNamespace(),
            seer=SimpleNamespace(),
            tmdb=self.tmdb,
            llm=SimpleNamespace(),
            session_factory=self.session_factory,
        )

    def add_item(
        self,
        *,
        item_id: str,
        title: str,
        media_type: str = "movie",
        tmdb_id: int | None = None,
        imdb_id: str | None = None,
        tvdb_id: int | None = None,
        overview: str = "",
        genres: list[str] | None = None,
        year: int | None = 1999,
        state: str = "available",
        payload: dict | None = None,
    ) -> None:
        with self.session_factory() as session:
            session.add(
                LibraryMedia(
                    source_provider="jellyfin",
                    media_server_id=item_id,
                    media_type=media_type,
                    title=title,
                    sort_title=title.lower(),
                    overview=overview,
                    production_year=year,
                    genres_json=json.dumps(genres or []),
                    state=state,
                    tmdb_id=tmdb_id,
                    imdb_id=imdb_id,
                    tvdb_id=tvdb_id,
                    payload_json=json.dumps(payload or {}),
                )
            )
            session.commit()

    def run(self, now: datetime, *, sleep=None, limit=None) -> dict:
        return asyncio.run(
            self.service.run_library_facts(now=now, limit=limit, sleep=sleep or _no_sleep)
        )

    def facts(self) -> dict[str, LibraryFact]:
        with self.session_factory() as session:
            return {row.title_key: row for row in session.scalars(select(LibraryFact))}


async def _no_sleep(seconds: float) -> None:
    return None


# ---------------------------------------------------------------------------
# Contract helpers and normalisation


def test_contract_key_timestamp_and_slug_helpers() -> None:
    assert v041_slug("The Matrix: Reloaded (2003)!") == "the-matrix-reloaded-2003"
    assert v041_title_key("movie", 603, "The Matrix") == "movie:603"
    assert v041_title_key("tv", None, "The Office") == "tv:slug:the-office"
    assert v041_slug("x" * 200) == "x" * 80
    assert v041_episode_key("tv:1396", "ep-9") == "tv:1396:item:ep-9"
    assert v041_timestamp(datetime(2026, 1, 5, 20, 0, 0, 999)) == "2026-01-05T20:00:00Z"
    assert v041_parse_timestamp("2026-01-05T20:00:00Z") == datetime(2026, 1, 5, 20, 0, 0)
    assert v041_parse_timestamp("2026-01-05T20:00:00.1230000Z") == datetime(2026, 1, 5, 20, 0, 0)
    assert v041_parse_timestamp("garbage") is None


def test_normalize_tmdb_facts_builds_contract_section4() -> None:
    facts = library_facts.normalize_tmdb_facts("movie", 603, movie_payload())
    assert facts["schema"] == FACTS_SCHEMA
    assert facts["title_key"] == "movie:603"
    assert facts["tmdb_id"] == 603
    assert facts["media_type"] == "movie"
    assert facts["keywords"] == ["artificial intelligence", "virtual reality", "chosen one"]
    assert facts["genres"] == ["Action", "Science Fiction"]
    assert facts["cast_top8"] == [f"Actor {index}" for index in range(1, 9)]
    assert facts["directors"] == ["Lana Wachowski", "Lilly Wachowski"]
    assert facts["writers"] == ["Lana Wachowski", "David Mitchell"]
    assert facts["creators"] == []
    assert facts["collection_id"] == 2344
    assert facts["collection_name"] == "The Matrix Collection"
    # Same-type only, no duplicates, never itself, order kept, capped at 20.
    assert facts["recommendations"] == [604, 605]
    assert facts["vote_count"] == 25000
    assert facts["vote_average"] == 8.2
    assert facts["overview"] == "A computer hacker learns the truth."

    show = library_facts.normalize_tmdb_facts("tv", 1396, tv_payload())
    assert show["title_key"] == "tv:1396"
    assert show["keywords"] == ["drug dealing"]
    assert show["cast_top8"] == ["Bryan Cranston", "Aaron Paul"]
    assert show["directors"] == []
    assert show["writers"] == ["Vince Gilligan", "Peter Gould"]
    assert show["creators"] == ["Vince Gilligan"]
    assert show["recommendations"] == [60059]

    # Missing overview falls back to the library overview; empty payload stays empty-safe.
    fallback = library_facts.normalize_tmdb_facts(
        "movie", 1, movie_payload(overview=""), fallback_overview="Library overview"
    )
    assert fallback["overview"] == "Library overview"
    empty = library_facts.normalize_tmdb_facts("movie", 2, {})
    assert empty["keywords"] == [] and empty["cast_top8"] == []
    assert empty["collection_id"] is None and empty["vote_average"] is None

    many = movie_payload(
        recommendations={"results": [{"id": 1000 + index, "media_type": "movie"} for index in range(30)]}
    )
    assert len(library_facts.normalize_tmdb_facts("movie", 603, many)["recommendations"]) == 20


def test_library_titles_carry_contract_section2_fields(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_item(
        item_id="movie-1",
        title="The Matrix",
        tmdb_id=603,
        imdb_id="tt0133093",
        overview="A hacker learns the truth.",
        genres=["Action", "Science Fiction"],
        payload={
            "DateCreated": "2020-01-01T05:30:00.0000000Z",
            "RunTimeTicks": 81_600_000_000,
            "OfficialRating": "R",
        },
    )
    harness.add_item(
        item_id="series-1",
        title="Breaking Bad",
        media_type="tv",
        tmdb_id=1396,
        tvdb_id=81189,
        overview="Chemistry teacher.",
        genres=["Drama"],
        year=2008,
    )

    with harness.session_factory() as session:
        titles = {entry["title_key"]: entry for entry in library_facts.collect_library_titles(session)}

    matrix = titles["movie:603"]
    assert matrix["media_type"] == "movie"
    assert matrix["imdb_id"] == "tt0133093"
    assert matrix["jellyfin_item_id"] == "movie-1"
    assert matrix["series_id"] is None
    assert matrix["year"] == 1999
    assert matrix["runtime_seconds"] == 8160
    assert matrix["official_rating"] == "R"
    assert matrix["library_added_at"] == "2020-01-01T05:30:00Z"
    assert matrix["available"] is True and matrix["on_demand"] is False
    assert matrix["genres"] == ["Action", "Science Fiction"]

    show = titles["tv:1396"]
    assert show["tvdb_id"] == 81189
    assert show["series_id"] == "series-1"
    assert show["jellyfin_item_id"] == "series-1"
    assert show["year"] == 2008
    # No DateCreated / RunTimeTicks stored for this row: both stay null.
    assert show["library_added_at"] is None
    assert show["runtime_seconds"] is None


# ---------------------------------------------------------------------------
# Background fetch, cache, refresh


def test_facts_fetched_cached_refreshed_slowly_and_imdb_only_resolved(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.tmdb.payloads[("movie", 603)] = movie_payload()
    harness.tmdb.payloads[("tv", 1396)] = tv_payload()
    harness.add_item(item_id="movie-1", title="The Matrix", tmdb_id=603)
    harness.add_item(item_id="series-1", title="Breaking Bad", media_type="tv", tmdb_id=1396)
    harness.add_item(item_id="movie-2", title="IMDb Only", imdb_id="tt1234567")
    harness.add_item(item_id="movie-3", title="No Ids At All")
    harness.tmdb.find_results[("movie", "tt1234567")] = 4242
    harness.tmdb.payloads[("movie", 4242)] = movie_payload(id=4242, title="IMDb Only")

    sleeps: list[float] = []

    async def record_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    t0 = datetime(2026, 12, 31, 3, 0, 0)
    result = harness.run(t0, sleep=record_sleep)
    assert result["status"] == "success"
    assert result["detail"]["fetched"] == 3
    assert result["detail"]["resolved"] == 1
    assert result["detail"]["calls"] == 4
    # Sequential pacing between the three due titles (four TMDb calls: three fetches + one /find).
    assert sleeps == [library_facts.FETCH_PAUSE_SECONDS] * 2

    facts = harness.facts()
    assert set(facts) == {"movie:603", "tv:1396", "movie:4242"}
    matrix = facts["movie:603"]
    assert matrix.status == "ok"
    assert matrix.refresh_after == t0 + timedelta(days=library_facts.REFRESH_DAYS)
    stored = json.loads(matrix.facts_json)
    assert stored["cast_top8"][0] == "Actor 1"
    assert stored["collection_id"] == 2344

    # The IMDb-only library row now carries its resolved TMDb id, so its key is the TMDb key.
    with harness.session_factory() as session:
        row = session.scalar(select(LibraryMedia).where(LibraryMedia.media_server_id == "movie-2"))
        assert row.tmdb_id == 4242

    # Second run the same day: nothing is due and nothing is fetched.
    calls_before = len(harness.tmdb.payload_calls) + len(harness.tmdb.find_calls)
    second = harness.run(t0 + timedelta(hours=2), sleep=record_sleep)
    assert second["detail"]["attempted"] == 0
    assert len(harness.tmdb.payload_calls) + len(harness.tmdb.find_calls) == calls_before

    # After the 180-day refresh window the titles become due again.
    later = t0 + timedelta(days=library_facts.REFRESH_DAYS, hours=1)
    third = harness.run(later, sleep=record_sleep)
    assert third["detail"]["fetched"] == 3
    assert harness.facts()["movie:603"].fetched_at == later

    # limit bounds one run without losing the rest.
    harness.tmdb.payloads[("movie", 7)] = movie_payload(id=7)
    harness.tmdb.payloads[("movie", 8)] = movie_payload(id=8)
    harness.add_item(item_id="movie-7", title="Seven", tmdb_id=7)
    harness.add_item(item_id="movie-8", title="Eight", tmdb_id=8)
    bounded = harness.run(later + timedelta(days=200), sleep=record_sleep, limit=1)
    assert bounded["detail"]["attempted"] == 1
    assert bounded["detail"]["due"] >= 2


def test_first_fill_runs_to_completion_in_one_paced_run(tmp_path) -> None:
    harness = Harness(tmp_path)
    titles = 305  # more than the old 300-per-run cap
    for index in range(1, titles + 1):
        harness.add_item(item_id=f"movie-{index}", title=f"Movie {index}", tmdb_id=index)
        harness.tmdb.payloads[("movie", index)] = movie_payload(id=index, title=f"Movie {index}")

    sleeps: list[float] = []

    async def record_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    t0 = datetime(2026, 12, 31, 3, 0, 0)
    result = harness.run(t0, sleep=record_sleep)
    assert result["status"] == "success"
    assert result["detail"]["fetched"] == titles
    assert result["detail"]["due"] == titles
    assert result["detail"]["attempted"] == titles
    # Paced between titles, but one single pass: no per-run cap leaves titles for later days.
    assert len(sleeps) == titles - 1
    assert set(sleeps) == {library_facts.FETCH_PAUSE_SECONDS}
    assert harness.service.get_library_facts_snapshot()["with_facts"] == titles
    assert library_facts.count_pending_facts(harness.service, now=t0) == 0


def test_missing_and_failed_titles_and_a_tmdb_outage_pause(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_item(item_id="movie-missing", title="Missing", tmdb_id=999)
    harness.tmdb.payloads.pop(("movie", 999), None)  # FakeTMDb answers 404 for unknown payloads
    harness.tmdb.payload_errors[("movie", 500)] = ExternalServiceError("TMDb request failed: timeout")
    harness.add_item(item_id="movie-500", title="Flaky", tmdb_id=500)
    harness.tmdb.payloads[("movie", 603)] = movie_payload()
    harness.add_item(item_id="movie-1", title="The Matrix", tmdb_id=603)

    t0 = datetime(2026, 12, 31, 3, 0, 0)
    first = harness.run(t0)
    assert first["detail"]["fetched"] == 1
    assert first["detail"]["missing"] == 1
    assert first["detail"]["failed"] == 1
    facts = harness.facts()
    assert facts["movie:999"].status == "missing"
    assert facts["movie:999"].refresh_after == t0 + timedelta(days=library_facts.MISSING_REFRESH_DAYS)
    assert facts["movie:500"].status == "failed"
    assert facts["movie:500"].attempts == 1
    # Failures back off for six hours and missing titles for thirty days: nothing is due yet.
    again = harness.run(t0 + timedelta(hours=1))
    assert again["detail"]["attempted"] == 0

    # Three consecutive transport failures pause the run instead of hammering TMDb.
    harness2 = Harness(tmp_path / "outage")
    for tmdb_id in (11, 12, 13, 14):
        harness2.add_item(item_id=f"movie-{tmdb_id}", title=f"Movie {tmdb_id}", tmdb_id=tmdb_id)
    harness2.tmdb.payload_error = ExternalServiceError("TMDb request failed: connection reset")
    paused = harness2.run(t0)
    assert paused["status"] == "paused"
    assert paused["detail"]["failed"] == 3
    with harness2.session_factory() as session:
        tasks = list(session.scalars(select(TaskRun).where(TaskRun.engine == "library_facts")))
    assert tasks[-1].status == "paused"

    # A failed refresh keeps the old facts usable instead of blanking the cache.
    harness3 = Harness(tmp_path / "stale")
    harness3.tmdb.payloads[("movie", 603)] = movie_payload()
    harness3.add_item(item_id="movie-1", title="The Matrix", tmdb_id=603)
    harness3.run(t0)
    old_facts = harness3.facts()["movie:603"].facts_json
    harness3.tmdb.payload_errors[("movie", 603)] = ExternalServiceError("TMDb request failed: reset")
    stale_at = t0 + timedelta(days=library_facts.REFRESH_DAYS + 1)
    harness3.run(stale_at)
    row = harness3.facts()["movie:603"]
    assert row.status == "ok"
    assert row.facts_json == old_facts
    assert row.last_error is not None
    assert row.refresh_after == stale_at + timedelta(hours=library_facts.RETRY_AFTER_HOURS)


def test_failed_title_stops_being_due_after_three_attempts(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_item(item_id="movie-500", title="Flaky", tmdb_id=500)
    harness.tmdb.payload_errors[("movie", 500)] = ExternalServiceError("TMDb request failed: timeout")

    t0 = datetime(2026, 12, 31, 3, 0, 0)
    for attempt in range(3):
        result = harness.run(t0 + timedelta(hours=7 * attempt))
        assert result["detail"]["failed"] == 1
        assert result["detail"]["attempted"] == 1
    assert harness.facts()["movie:500"].attempts == 3
    assert len(harness.tmdb.payload_calls) == 3

    # Three failures reached: the title is no longer due, even long after the retry window.
    later = harness.run(t0 + timedelta(days=30))
    assert later["detail"]["attempted"] == 0
    assert later["detail"]["due"] == 0
    assert len(harness.tmdb.payload_calls) == 3


def test_imdb_only_title_without_a_tmdb_match_is_missing_for_a_while(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_item(item_id="movie-2", title="Obscure Film", imdb_id="tt7654321")
    harness.tmdb.find_results[("movie", "tt7654321")] = None

    t0 = datetime(2026, 12, 31, 3, 0, 0)
    first = harness.run(t0)
    assert first["detail"]["missing"] == 1
    assert harness.tmdb.find_calls == [("movie", "tt7654321")]
    facts = harness.facts()
    assert facts["movie:slug:obscure-film"].status == "missing"

    # Not retried on the next run inside the missing window.
    harness.run(t0 + timedelta(days=1))
    assert len(harness.tmdb.find_calls) == 1
    harness.run(t0 + timedelta(days=library_facts.MISSING_REFRESH_DAYS + 1))
    assert len(harness.tmdb.find_calls) == 2


def test_without_tmdb_or_with_the_switch_off_nothing_is_fetched(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_item(item_id="movie-1", title="The Matrix", tmdb_id=603)
    harness.tmdb.enabled = False
    result = harness.run(datetime(2026, 12, 31, 3, 0, 0))
    assert result["status"] == "skipped"
    assert harness.tmdb.payload_calls == []
    assert harness.facts() == {}
    with harness.session_factory() as session:
        assert list(session.scalars(select(TaskRun))) == []
    snapshot = harness.service.get_library_facts_snapshot()
    assert snapshot["tmdb_enabled"] is False
    assert snapshot["library_titles"] == 1
    assert snapshot["with_facts"] == 0

    off = Harness(tmp_path / "off", library_facts_enabled=False)
    off.add_item(item_id="movie-1", title="The Matrix", tmdb_id=603)
    off.tmdb.payloads[("movie", 603)] = movie_payload()
    disabled = off.run(datetime(2026, 12, 31, 3, 0, 0))
    assert disabled["status"] == "disabled"
    assert off.tmdb.payload_calls == []
    with off.session_factory() as session:
        assert list(session.scalars(select(TaskRun))) == []


def test_snapshot_and_settings_page(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.tmdb.payloads[("movie", 603)] = movie_payload()
    harness.add_item(item_id="movie-1", title="The Matrix", tmdb_id=603)
    harness.add_item(item_id="movie-2", title="No Ids")
    harness.run(datetime(2026, 12, 31, 3, 0, 0))

    snapshot = harness.service.get_library_facts_snapshot()
    assert snapshot["enabled"] is True
    assert snapshot["tmdb_enabled"] is True
    assert snapshot["library_titles"] == 2
    assert snapshot["with_facts"] == 1
    assert snapshot["without_ids"] == 1
    assert snapshot["due"] == 0
    assert snapshot["refresh_days"] == library_facts.REFRESH_DAYS
    assert snapshot["task"]["status"] == "success"
    assert snapshot["newest_fetched_at"].endswith("Z")

    facts = harness.service.get_tmdb_facts(["movie:603", "tv:1396"])
    assert list(facts) == ["movie:603"]
    assert facts["movie:603"]["keywords"][0] == "artificial intelligence"

    from app.main import app

    with TestClient(app) as client:
        response = client.get("/settings/library-facts")
        assert response.status_code == 200
        assert "Library Facts Enabled" in response.text
        assert "180 days" in response.text
        status = client.get("/api/settings/library-facts/status")
        assert status.status_code == 200
        assert status.json()["ok"] is True
        assert "with_facts" in status.json()["snapshot"]


def test_tmdb_client_facts_payload_and_imdb_find_shapes() -> None:
    calls: list[tuple[str, str, dict]] = []

    async def fake_request(self, method, path, *, params=None, json_body=None, headers=None, timeout=None):
        calls.append((method, path, dict(params or {})))
        if path == "/find/tt0133093":
            return {"movie_results": [{"id": 603}], "tv_results": [{"id": 999}]}
        if path == "/find/tt7654321":
            return {"movie_results": [], "tv_results": []}
        if path == "/movie/603":
            return movie_payload()
        if path == "/tv/1396":
            return tv_payload()
        raise AssertionError(path)

    client = TMDbClient(Settings(tmdb_api_key="test-key"))
    TMDbClient._request = fake_request  # type: ignore[method-assign]
    try:
        payload = asyncio.run(client.get_facts_payload("movie", 603))
        assert payload["id"] == 603
        assert calls[-1][0:2] == ("GET", "/movie/603")
        assert calls[-1][2]["append_to_response"] == "keywords,credits,recommendations,release_dates"
        assert calls[-1][2]["language"] == "en-US"
        assert calls[-1][2]["api_key"] == "test-key"

        asyncio.run(client.get_facts_payload("tv", 1396))
        assert calls[-1][2]["append_to_response"] == "keywords,aggregate_credits,recommendations,content_ratings"

        assert asyncio.run(client.find_tmdb_id_by_imdb("tt0133093", "movie")) == 603
        assert calls[-1][0:2] == ("GET", "/find/tt0133093")
        assert calls[-1][2]["external_source"] == "imdb_id"
        assert asyncio.run(client.find_tmdb_id_by_imdb("tt0133093", "tv")) == 999
        assert asyncio.run(client.find_tmdb_id_by_imdb("tt7654321", "movie")) is None
        assert asyncio.run(client.find_tmdb_id_by_imdb("not-an-imdb-id", "movie")) is None
    finally:
        del TMDbClient._request

    disabled = TMDbClient(Settings())
    assert asyncio.run(disabled.get_facts_payload("movie", 603)) == {}
    assert asyncio.run(disabled.find_tmdb_id_by_imdb("tt0133093", "movie")) is None
