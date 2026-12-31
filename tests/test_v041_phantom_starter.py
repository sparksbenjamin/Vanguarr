from contextlib import contextmanager
from types import SimpleNamespace

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.core.db import Base
from app.core.settings import Settings
from app.core.v041_phantom import (
    filter_phantom_history_items,
    is_phantom_history_item,
    is_phantom_viewing_event,
)
from app.core.v041_scoring import score_recipe
from app.core.services import VanguarrService


PHANTOM_LIVE_ITEM = {
    "Id": "gelato-series-1",
    "Name": "Trending Gelato Series",
    "Type": "Series",
    "ProviderIds": {"Tmdb": "9999"},
    "UserData": {
        "Played": True,
        "PlayCount": 0,
        "LastPlayedDate": None,
    },
}


def _title(key: str, media_type: str, title: str, tmdb_id: int, **extra) -> dict:
    data = {
        "title_key": key,
        "media_type": media_type,
        "tmdb_id": tmdb_id,
        "title": title,
        "genres": ["Drama"],
        "overview": "A story.",
        "library_added_at": "2020-01-01T00:00:00Z",
        "available": True,
        "on_demand": False,
    }
    data.update(extra)
    return data


def _starter_library() -> tuple[list[dict], dict[str, dict], list[str]]:
    library: list[dict] = []
    facts: dict[str, dict] = {}
    allowed: list[str] = []
    for index in range(25):
        key = f"movie:{index + 1}"
        title = f"Movie {index + 1:02d}"
        rating = 6.0 + (index % 5) * 0.5
        library.append(_title(key, "movie", title, index + 1, community_rating=rating))
        facts[key] = {
            "title_key": key,
            "media_type": "movie",
            "tmdb_id": index + 1,
            "keywords": ["drama"],
            "genres": ["Drama"],
            "cast_top8": [],
            "directors": [],
            "writers": [],
            "creators": [],
            "collection_id": None,
            "collection_name": None,
            "recommendations": [],
            "vote_count": (index + 1) * 100,
            "vote_average": rating,
            "overview": "A story.",
        }
        if index != 24:
            allowed.append(key)
    for index in range(25):
        key = f"tv:{index + 1}"
        title = f"Show {index + 1:02d}"
        rating = 6.0 + (index % 5) * 0.5
        library.append(_title(key, "tv", title, 100 + index + 1, community_rating=rating))
        facts[key] = {
            "title_key": key,
            "media_type": "tv",
            "tmdb_id": 100 + index + 1,
            "keywords": ["drama"],
            "genres": ["Drama"],
            "cast_top8": [],
            "directors": [],
            "writers": [],
            "creators": [],
            "collection_id": None,
            "collection_name": None,
            "recommendations": [],
            "vote_count": (index + 1) * 100,
            "vote_average": rating,
            "overview": "A story.",
        }
        if index != 24:
            allowed.append(key)
    return library, facts, allowed


def test_phantom_live_shape_requires_no_count_no_date_no_session() -> None:
    assert is_phantom_history_item(PHANTOM_LIVE_ITEM) is True
    assert is_phantom_history_item(PHANTOM_LIVE_ITEM, session_item_ids={"gelato-series-1"}) is False
    assert is_phantom_history_item(PHANTOM_LIVE_ITEM, session_series_ids={"gelato-series-1"}) is False

    by_date = {
        "Id": "movie-1",
        "Name": "Real Movie",
        "Type": "Movie",
        "UserData": {"Played": True, "PlayCount": 0, "LastPlayedDate": "2026-01-05T20:00:00Z"},
    }
    by_count = {
        "Id": "movie-2",
        "Name": "Counted Movie",
        "Type": "Movie",
        "UserData": {"Played": True, "PlayCount": 2, "LastPlayedDate": None},
    }
    assert is_phantom_history_item(by_date) is False
    assert is_phantom_history_item(by_count) is False
    assert filter_phantom_history_items([PHANTOM_LIVE_ITEM, by_date, by_count]) == [
        by_date,
        by_count,
    ]
    assert is_phantom_viewing_event(
        {
            "source": "jellyfin_history",
            "media_type": "tv",
            "title_key": "tv:9999",
            "started_at": None,
            "play_count": 0,
            "is_tiny": False,
            "is_autoplay": False,
            "is_invalid": False,
        }
    ) is True
    assert is_phantom_viewing_event(
        {
            "source": "jellyfin_history",
            "media_type": "tv",
            "title_key": "tv:9999",
            "started_at": "2026-01-05T20:00:00Z",
            "finish_share": 1.0,
        }
    ) is False


def test_phantom_series_is_dropped_from_profile_and_already_watched_but_suggestable() -> None:
    filtered = filter_phantom_history_items([PHANTOM_LIVE_ITEM])
    assert filtered == []
    summary = VanguarrService._build_profile_history_context(filtered, favorite_items=[])
    assert int(summary.get("history_count") or 0) == 0
    assert summary.get("top_titles") == []

    exclusion = VanguarrService._build_suggestion_exclusion_context(
        filtered,
        [],
        recent_cooldown_days=14,
        repeat_watch_cutoff=3,
    )
    candidate = {
        "media_type": "tv",
        "media_id": 9999,
        "title": "Trending Gelato Series",
        "external_ids": {"tmdb": "9999"},
        "sources": ["library:indexed"],
    }
    assert VanguarrService._suggestion_exclusion_reason(candidate, exclusion) is None

    phantom_exclusion = VanguarrService._build_suggestion_exclusion_context(
        [PHANTOM_LIVE_ITEM],
        [],
        recent_cooldown_days=14,
        repeat_watch_cutoff=3,
    )
    assert VanguarrService._suggestion_exclusion_reason(candidate, phantom_exclusion) == "already_watched"


def test_service_phantom_filter_keeps_phantom_with_local_session() -> None:
    class FakeSession:
        def __init__(self, rows):
            self.rows = rows

        def scalars(self, _statement):
            return self.rows

    class DummyService:
        settings = SimpleNamespace(media_server_provider="jellyfin")

        def __init__(self, rows):
            self.rows = rows

        @contextmanager
        def session_scope(self):
            yield FakeSession(self.rows)

    no_sessions = DummyService([])
    filtered = VanguarrService._filter_phantom_playback_history(
        no_sessions,
        "alex",
        [PHANTOM_LIVE_ITEM],
    )
    assert filtered == []

    session_row = SimpleNamespace(
        item_id="ep-1",
        series_id="gelato-series-1",
        is_invalid=False,
    )
    with_session = DummyService([session_row])
    filtered_with_session = VanguarrService._filter_phantom_playback_history(
        with_session,
        "alex",
        [PHANTOM_LIVE_ITEM],
    )
    assert filtered_with_session == [PHANTOM_LIVE_ITEM]


def test_profile_architect_history_fetch_drops_live_phantom_for_both_accounts(tmp_path) -> None:
    import asyncio

    class FakeMediaServer:
        async def list_users(self):
            return [
                {"Id": "user-alice", "Name": "alice"},
                {"Id": "user-bob", "Name": "bob"},
            ]

        async def get_playback_history(self, user_id, limit=None):
            return [dict(PHANTOM_LIVE_ITEM, Id=f"gelato-{user_id}")]

        async def get_favorite_items(self, user_id, limit=None):
            return []

    engine = create_engine("sqlite:///:memory:", connect_args={"check_same_thread": False})
    session_factory = sessionmaker(
        bind=engine, autoflush=False, autocommit=False, expire_on_commit=False
    )
    Base.metadata.create_all(bind=engine)
    settings = Settings(
        data_dir=tmp_path / "data",
        profiles_dir=tmp_path / "profiles",
        logs_dir=tmp_path / "logs",
        log_file=tmp_path / "logs" / "vanguarr.log",
        suggestions_enabled=False,
        profile_llm_enrichment_enabled=False,
    )
    service = VanguarrService(
        settings=settings,
        media_server=FakeMediaServer(),
        seer=SimpleNamespace(),
        tmdb=SimpleNamespace(enabled=False),
        llm=SimpleNamespace(),
        session_factory=session_factory,
    )
    seen_histories: dict[str, list[dict]] = {}

    async def fake_compose(username, history, **_kwargs):
        seen_histories[username] = list(history)
        return (
            {
                "username": username,
                "profile_state": "ready",
                "history_count": len(history),
                "top_titles": [],
                "summary_block": "No plays yet.",
            },
            [],
        )

    service._compose_profile_payload = fake_compose  # type: ignore[method-assign]

    result = asyncio.run(service.run_profile_architect())
    assert result["status"] == "success"
    assert seen_histories == {"alice": [], "bob": []}
    for username in ("alice", "bob"):
        payload = service.profile_store.read_payload(username)
        assert payload["profile_state"] == "ready"
        assert payload["history_count"] == 0
        assert payload["top_titles"] == []


def test_starter_list_is_20_movies_20_shows_labelled_and_respects_limits() -> None:
    library, facts, allowed = _starter_library()
    # Adult/outside-limit title and a blocked title must never appear.
    allowed = [key for key in allowed if key not in {"movie:23", "movie:24"}]
    adult_key = "movie:24"
    payload = {
        "username": "child",
        "library_titles": library,
        "allowed_title_keys": allowed,
        "blocked_title_keys": ["tv:23"],
        "viewing": {"events": [], "titles": {}},
        "household": {
            "parent": {
                "events": [
                    {
                        "event_id": "p1",
                        "media_type": "movie",
                        "title_key": "movie:1",
                        "started_at": "2025-12-20T20:00:00Z",
                        "finish_share": 0.9,
                        "is_tiny": False,
                        "is_autoplay": False,
                        "is_invalid": False,
                    },
                    {
                        "event_id": "p2",
                        "media_type": "movie",
                        "title_key": adult_key,
                        "started_at": "2025-12-20T21:00:00Z",
                        "finish_share": 0.9,
                        "is_tiny": False,
                        "is_autoplay": False,
                        "is_invalid": False,
                    },
                ],
                "titles": {},
            }
        },
        "tmdb_facts": facts,
        "cutoff_at": "2025-12-31T00:00:00Z",
    }
    result = score_recipe(payload, username="child")
    assert result["thin_profile"] is True
    assert result["starter_list"] is True
    movies = [item for item in result["titles"] if item["media_type"] == "movie"]
    shows = [item for item in result["titles"] if item["media_type"] == "tv"]
    assert len(movies) == 20
    assert len(shows) == 20
    assert all(item["label"] == "starter" for item in result["titles"])
    assert all("starter_components" in item for item in result["titles"])
    movie_keys = {item["title_key"] for item in movies}
    assert adult_key not in movie_keys
    assert "movie:23" not in movie_keys
    assert "tv:23" not in {item["title_key"] for item in shows}
    assert "movie:1" in movie_keys  # household favorite within limits
    assert any(
        "household favorite" in reason
        for reason in next(item for item in movies if item["title_key"] == "movie:1")["reasons"]
    )
    assert all(1 <= item["rank"] <= 20 for item in result["titles"])


def test_starter_list_never_empty_with_phantom_only_or_no_facts() -> None:
    library, _facts, _allowed = _starter_library()
    phantom_event = {
        "event_id": "phantom",
        "media_type": "tv",
        "title_key": "tv:25",
        "episode_key": "tv:25:item:phantom",
        "started_at": None,
        "finish_share": None,
        "source": "jellyfin_history",
        "play_count": 0,
        "is_tiny": False,
        "is_autoplay": False,
        "is_invalid": False,
    }
    payload = {
        "username": "quiet",
        "library_titles": library,
        "allowed_title_keys": None,
        "blocked_title_keys": [],
        "viewing": {"events": [phantom_event], "titles": {}},
        "household": {},
        "tmdb_facts": {},  # no TMDb facts at all
        "cutoff_at": "2025-12-31T00:00:00Z",
    }
    result = score_recipe(payload, username="quiet")
    assert result["thin_profile"] is True
    assert result["starter_list"] is True
    assert len([item for item in result["titles"] if item["media_type"] == "movie"]) == 20
    assert len([item for item in result["titles"] if item["media_type"] == "tv"]) == 20
    # The phantom series is not treated as watched, so it can still be suggested.
    assert "tv:25" in {item["title_key"] for item in result["titles"]}
    assert all(item["reasons"] for item in result["titles"])


def test_phantom_event_does_not_exclude_series_from_recipe_profile_or_watched() -> None:
    library, facts, _allowed = _starter_library()
    events = [
        {
            "event_id": "real1",
            "media_type": "movie",
            "title_key": "movie:1",
            "started_at": "2025-12-01T20:00:00Z",
            "finish_share": 0.9,
            "source": "playback_reporting",
            "is_tiny": False,
            "is_autoplay": False,
            "is_invalid": False,
        },
        {
            "event_id": "real2",
            "media_type": "movie",
            "title_key": "movie:2",
            "started_at": "2025-12-02T20:00:00Z",
            "finish_share": 0.9,
            "source": "playback_reporting",
            "is_tiny": False,
            "is_autoplay": False,
            "is_invalid": False,
        },
        {
            "event_id": "real3",
            "media_type": "movie",
            "title_key": "movie:3",
            "started_at": "2025-12-03T20:00:00Z",
            "finish_share": 0.9,
            "source": "playback_reporting",
            "is_tiny": False,
            "is_autoplay": False,
            "is_invalid": False,
        },
        {
            "event_id": "phantom",
            "media_type": "tv",
            "title_key": "tv:25",
            "episode_key": "tv:25:item:phantom",
            "started_at": None,
            "finish_share": None,
            "source": "jellyfin_history",
            "play_count": 0,
            "is_tiny": False,
            "is_autoplay": False,
            "is_invalid": False,
        },
    ]
    payload = {
        "username": "alex",
        "library_titles": library,
        "allowed_title_keys": None,
        "blocked_title_keys": [],
        "viewing": {"events": events, "titles": {}},
        "household": {},
        "tmdb_facts": facts,
        "cutoff_at": "2025-12-31T00:00:00Z",
    }
    result = score_recipe(payload, username="alex")
    assert result["thin_profile"] is False
    assert result["starter_list"] is False
    keys = {item["title_key"] for item in result["titles"]}
    assert "tv:25" in keys  # phantom not in watched, so it can be suggested
    assert "movie:1" not in keys  # real watched title still excluded
