import asyncio

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from app.api.base import ExternalServiceError
from app.api.jellyfin import JellyfinClient
from app.core.db import Base
from app.core.models import SuggestedMedia, TaskRun
from app.core.services import VanguarrService
from app.core.settings import Settings
from types import SimpleNamespace


def _client() -> JellyfinClient:
    return JellyfinClient(
        Settings(
            jellyfin_base_url="http://jellyfin.test",
            jellyfin_api_key="test-token",
            profile_use_full_history=True,
        )
    )


def test_history_paging_uses_history_timeout_and_retries_timed_out_page_with_smaller_size() -> None:
    client = _client()
    calls: list[dict] = []

    async def fake_request(method, path, params=None, timeout=None, **kwargs):
        params = dict(params or {})
        calls.append({"path": path, "params": params, "timeout": timeout})
        if params.get("ids"):
            return {
                "Items": [
                    {
                        "Id": params["ids"],
                        "Name": "Series One",
                        "Genres": ["Drama"],
                        "Overview": "Series overview.",
                        "CommunityRating": 8.4,
                        "ProviderIds": {"Tmdb": "99"},
                        "ProductionYear": 2020,
                    }
                ]
            }
        if params.get("limit") == 200:
            raise ExternalServiceError("Jellyfin request failed: ReadTimeout")
        return {
            "Items": [
                {
                    "Id": "ep-1",
                    "SeriesId": "series-1",
                    "SeriesName": "Series One",
                    "Type": "Episode",
                    "UserData": {"LastPlayedDate": "2026-01-01T00:00:00Z"},
                }
            ],
            "TotalRecordCount": 1,
        }

    client._request = fake_request  # type: ignore[method-assign]

    history = asyncio.run(client.get_playback_history("user-1"))

    assert len(history) == 1
    assert history[0]["Genres"] == ["Drama"]
    assert history[0]["Overview"] == "Series overview."
    page_calls = [call for call in calls if not call["params"].get("ids")]
    assert [(call["params"]["limit"], call["params"]["startIndex"]) for call in page_calls] == [
        (200, 0),
        (50, 0),
    ]
    assert all(call["timeout"] == 60.0 for call in page_calls)
    assert "Overview" not in page_calls[0]["params"]["fields"]
    assert page_calls[0]["params"]["fields"] == "UserData,SeriesName,SeriesId"
    metadata_calls = [call for call in calls if call["params"].get("ids")]
    assert [call["params"]["ids"] for call in metadata_calls] == ["series-1"]
    assert "Overview" in metadata_calls[0]["params"]["fields"]


def test_history_paging_raises_after_second_timeout_and_never_returns_partial_history() -> None:
    client = _client()
    calls: list[tuple[int, int]] = []

    async def fake_request(method, path, params=None, timeout=None, **kwargs):
        params = dict(params or {})
        calls.append((int(params.get("startIndex") or 0), int(params.get("limit") or 0)))
        if params.get("startIndex") == 0 and params.get("limit") == 200:
            return {
                "Items": [{"Id": "movie-1", "Name": "One", "Type": "Movie"}],
                "TotalRecordCount": 2,
            }
        raise ExternalServiceError("Jellyfin request failed: ReadTimeout")

    client._request = fake_request  # type: ignore[method-assign]

    with pytest.raises(ExternalServiceError, match="ReadTimeout"):
        asyncio.run(client.get_playback_history("user-1"))

    assert calls[0] == (0, 200)
    assert calls[1:] == [(1, 200), (1, 50)]


def test_history_enrichment_looks_up_metadata_once_per_series_and_movie() -> None:
    client = _client()
    metadata_ids: list[str] = []

    async def fake_request(method, path, params=None, timeout=None, **kwargs):
        params = dict(params or {})
        if params.get("ids"):
            metadata_id = str(params["ids"])
            metadata_ids.append(metadata_id)
            return {
                "Items": [
                    {
                        "Id": metadata_id,
                        "Name": f"Title {metadata_id}",
                        "Genres": ["Drama", f"Genre {metadata_id}"],
                        "Overview": f"Overview {metadata_id}",
                        "CommunityRating": 8.0,
                        "ProviderIds": {"Tmdb": "123"},
                        "ProductionYear": 2021,
                    }
                ]
            }
        return {
            "Items": [
                {"Id": "ep-1", "SeriesId": "series-1", "SeriesName": "Show 1", "Type": "Episode"},
                {"Id": "ep-2", "SeriesId": "series-1", "SeriesName": "Show 1", "Type": "Episode"},
                {"Id": "ep-3", "SeriesId": "series-2", "SeriesName": "Show 2", "Type": "Episode"},
                {"Id": "movie-1", "Name": "Movie 1", "Type": "Movie"},
            ],
            "TotalRecordCount": 4,
        }

    client._request = fake_request  # type: ignore[method-assign]

    history = asyncio.run(client.get_playback_history("user-1"))
    asyncio.run(client.get_playback_history("user-1"))

    assert [item["Id"] for item in history] == ["ep-1", "ep-2", "ep-3", "movie-1"]
    assert metadata_ids == ["series-1", "series-2", "movie-1"]
    assert history[0]["Genres"] == ["Drama", "Genre series-1"]
    assert history[0]["Overview"] == "Overview series-1"
    assert history[0]["ProviderIds"] == {"Tmdb": "123"}
    assert history[1]["Genres"] == ["Drama", "Genre series-1"]
    assert history[3]["Overview"] == "Overview movie-1"


class _FakeMediaServer:
    def __init__(self) -> None:
        self.history_calls: list[str] = []

    async def list_users(self):
        return [
            {"Id": "user-good", "Name": "alice"},
            {"Id": "user-bad", "Name": "bob"},
        ]

    async def get_playback_history(self, user_id, limit=None):
        self.history_calls.append(str(user_id))
        if user_id == "user-bad":
            raise ExternalServiceError("Jellyfin request failed: ReadTimeout")
        return [
            {
                "Name": "Old Film",
                "Type": "Movie",
                "Genres": ["Drama"],
                "CommunityRating": 8.1,
                "ProviderIds": {"Tmdb": "101"},
                "UserData": {"LastPlayedDate": "2026-01-01T00:00:00Z"},
            }
        ]

    async def get_favorite_items(self, user_id, limit=None):
        return []


def _service(tmp_path, *, suggestions_enabled: bool) -> tuple[VanguarrService, sessionmaker]:
    engine = create_engine("sqlite:///:memory:", connect_args={"check_same_thread": False})
    session_factory = sessionmaker(bind=engine, autoflush=False, autocommit=False, expire_on_commit=False)
    Base.metadata.create_all(bind=engine)
    settings = Settings(
        data_dir=tmp_path / "data",
        profiles_dir=tmp_path / "profiles",
        logs_dir=tmp_path / "logs",
        log_file=tmp_path / "logs" / "vanguarr.log",
        suggestions_enabled=suggestions_enabled,
        profile_llm_enrichment_enabled=False,
    )
    service = VanguarrService(
        settings=settings,
        media_server=_FakeMediaServer(),
        seer=SimpleNamespace(),
        tmdb=SimpleNamespace(enabled=False),
        llm=SimpleNamespace(),
        session_factory=session_factory,
    )
    return service, session_factory


def test_one_user_timeout_keeps_last_good_profile_and_is_named_in_run_summary(tmp_path) -> None:
    service, session_factory = _service(tmp_path, suggestions_enabled=False)
    service.profile_store.write_payload(
        "bob",
        {"username": "bob", "profile_state": "ready", "operator_notes": "last good bob"},
    )

    result = asyncio.run(service.run_profile_architect())

    stored_bob = service.profile_store.read_payload("bob")
    assert stored_bob["operator_notes"] == "last good bob"
    assert result["status"] == "partial"
    assert "Failed users: bob" in result["summary"]
    assert "bob" in result["summary"]
    with session_factory() as session:
        task = session.scalars(
            select(TaskRun).where(TaskRun.engine == "profile_architect").order_by(TaskRun.id.desc())
        ).first()
    assert task is not None
    assert "Failed users: bob" in task.summary
    assert any(error.startswith("bob:") for error in result["errors"])


def test_one_user_timeout_keeps_last_good_suggestion_list_and_is_named(tmp_path) -> None:
    service, session_factory = _service(tmp_path, suggestions_enabled=True)
    with session_factory() as session:
        session.add(
            SuggestedMedia(
                jellyfin_user_id="userbad",
                username="bob",
                rank=1,
                media_type="movie",
                title="Keep Me",
                score=0.9,
            )
        )
        session.commit()

    result = asyncio.run(service.run_suggested_for_you(username="bob"))

    with session_factory() as session:
        rows = list(session.scalars(select(SuggestedMedia).where(SuggestedMedia.username == "bob")))
    assert [row.title for row in rows] == ["Keep Me"]
    assert result["status"] == "partial"
    assert "Failed users: bob" in result["summary"]
    assert any(error.startswith("bob:") for error in result["errors"])


def test_history_title_limit_and_timeout_retry_both_survive_in_one_loop() -> None:
    client = JellyfinClient(
        Settings(
            jellyfin_base_url="http://jellyfin.test",
            jellyfin_api_key="test-token",
            profile_use_full_history=False,
            profile_history_limit=2,
        )
    )
    calls: list[dict] = []

    async def fake_request(method, path, params=None, timeout=None, **kwargs):
        params = dict(params or {})
        calls.append({"params": params, "timeout": timeout})
        if params.get("ids"):
            return {
                "Items": [
                    {
                        "Id": params["ids"],
                        "Name": f"Title {params['ids']}",
                        "Genres": ["Drama"],
                        "Overview": "Overview.",
                    }
                ]
            }
        if params.get("limit") == 200:
            raise ExternalServiceError("Jellyfin request failed: ReadTimeout")
        return {
            "Items": [
                {
                    "Id": "ep-1",
                    "SeriesId": "show-a",
                    "SeriesName": "Show A",
                    "Type": "Episode",
                    "UserData": {"LastPlayedDate": "2026-01-03T00:00:00Z"},
                },
                {
                    "Id": "ep-2",
                    "SeriesId": "show-a",
                    "SeriesName": "Show A",
                    "Type": "Episode",
                    "UserData": {"LastPlayedDate": "2026-01-02T00:00:00Z"},
                },
                {
                    "Id": "movie-b",
                    "Name": "Movie B",
                    "Type": "Movie",
                    "UserData": {"LastPlayedDate": "2026-01-01T00:00:00Z"},
                },
                {
                    "Id": "movie-c",
                    "Name": "Movie C",
                    "Type": "Movie",
                    "UserData": {"LastPlayedDate": "2025-12-31T00:00:00Z"},
                },
            ],
            "TotalRecordCount": 4,
        }

    client._request = fake_request  # type: ignore[method-assign]
    history = asyncio.run(client.get_playback_history("user-1"))

    page_calls = [call for call in calls if not call["params"].get("ids")]
    assert [(call["params"]["limit"], call["params"]["startIndex"]) for call in page_calls] == [
        (200, 0),
        (50, 0),
    ]
    assert all(call["timeout"] == 60.0 for call in page_calls)
    assert [item["Id"] for item in history] == ["ep-1", "ep-2", "movie-b"]
    assert all("Overview" in item for item in history)


def test_history_title_limit_still_refuses_partial_history_after_timeout() -> None:
    client = JellyfinClient(
        Settings(
            jellyfin_base_url="http://jellyfin.test",
            jellyfin_api_key="test-token",
            profile_use_full_history=False,
            profile_history_limit=2,
        )
    )
    calls: list[tuple[int, int]] = []

    async def fake_request(method, path, params=None, timeout=None, **kwargs):
        params = dict(params or {})
        calls.append((int(params.get("startIndex") or 0), int(params.get("limit") or 0)))
        if params.get("startIndex") == 0 and params.get("limit") == 200:
            return {
                "Items": [
                    {
                        "Id": "ep-1",
                        "SeriesId": "show-a",
                        "SeriesName": "Show A",
                        "Type": "Episode",
                    }
                ],
                "TotalRecordCount": 3,
            }
        raise ExternalServiceError("Jellyfin request failed: ReadTimeout")

    client._request = fake_request  # type: ignore[method-assign]
    with pytest.raises(ExternalServiceError, match="ReadTimeout"):
        asyncio.run(client.get_playback_history("user-1"))
    assert calls[0] == (0, 200)
    assert calls[1:] == [(1, 200), (1, 50)]
