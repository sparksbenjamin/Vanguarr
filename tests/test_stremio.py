from datetime import date, datetime
from types import SimpleNamespace
import asyncio

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from app.api import stremio
from app.api.tmdb import TMDbClient
from app.core.db import Base
from app.core.models import StremioCatalogItem
from app.core.settings import Settings
from app.core.services import VanguarrService


def _make_service(settings: Settings | None = None) -> tuple[VanguarrService, sessionmaker]:
    engine = create_engine("sqlite:///:memory:", future=True)
    testing_session_local = sessionmaker(
        bind=engine,
        autoflush=False,
        autocommit=False,
        expire_on_commit=False,
    )
    Base.metadata.create_all(bind=engine)
    service = VanguarrService(
        settings=settings or Settings(),
        media_server=SimpleNamespace(),
        seer=SimpleNamespace(),
        tmdb=SimpleNamespace(),
        llm=SimpleNamespace(),
        session_factory=testing_session_local,
    )
    return service, testing_session_local


def _catalog_item(username: str, **overrides: object) -> StremioCatalogItem:
    now = datetime.utcnow()
    payload = {
        "created_at": now,
        "updated_at": now,
        "username": username,
        "rank": 1,
        "stremio_type": "movie",
        "media_type": "movie",
        "imdb_id": "tt0133093",
        "tmdb_id": 603,
        "title": "The Matrix",
        "overview": "A hacker learns the truth about reality.",
        "year": 1999,
        "rating": 8.2,
        "confidence": 0.8,
        "poster_url": "https://image.tmdb.org/t/p/w500/matrix.jpg",
        "genres": "Action,Science Fiction",
        "sources": "seer_recommendations",
        "payload_json": "{}",
    }
    payload.update(overrides)
    return StremioCatalogItem(**payload)


def test_profile_slug_and_catalog_ids() -> None:
    assert stremio.profile_slug("Emily Sparks") == "emily-sparks"
    assert stremio.profile_slug("  ") == "profile"
    assert stremio.catalog_id_for("emily", "movie") == "vanguarr-emily-movies"
    assert stremio.catalog_id_for("emily", "series") == "vanguarr-emily-shows"


def test_build_catalog_definitions_handles_household_collision() -> None:
    definitions = stremio.build_catalog_definitions(["All", "Emily"], include_household=True)
    ids = {(entry["type"], entry["id"]) for entry in definitions}

    assert ("movie", "vanguarr-all-profile-movies") in ids
    assert ("movie", "vanguarr-emily-movies") in ids
    assert ("series", "vanguarr-emily-shows") in ids
    assert ("movie", "vanguarr-all-movies") in ids
    assert ("series", "vanguarr-all-shows") in ids

    household_entries = [entry for entry in definitions if entry["username"] is None]
    assert {entry["type"] for entry in household_entries} == {"movie", "series"}


def test_build_manifest_lists_catalogs_and_declares_skip() -> None:
    definitions = stremio.build_catalog_definitions(["Emily"], include_household=False)
    manifest = stremio.build_manifest(version="1.0.0", catalog_definitions=definitions)

    assert manifest["id"] == stremio.ADDON_ID
    assert manifest["version"] == "1.0.0"
    assert manifest["resources"] == ["catalog"]
    assert manifest["types"] == ["movie", "series"]
    assert manifest["behaviorHints"] == {"configurable": False}
    assert [catalog["id"] for catalog in manifest["catalogs"]] == [
        "vanguarr-emily-movies",
        "vanguarr-emily-shows",
    ]
    assert all(catalog["extra"] == [{"name": "skip", "isRequired": False}] for catalog in manifest["catalogs"])
    assert manifest["catalogs"][0]["name"] == "Vanguarr: Emily Movies"


def test_meta_from_item_requires_valid_imdb_id() -> None:
    assert stremio.meta_from_item({"imdb_id": "", "stremio_type": "movie", "title": "No Id"}) is None
    assert stremio.meta_from_item({"imdb_id": "tmdb:603", "stremio_type": "movie", "title": "Bad Id"}) is None
    assert stremio.meta_from_item({"imdb_id": "tt0133093", "stremio_type": "podcast", "title": "Bad Type"}) is None
    assert stremio.meta_from_item({"imdb_id": "tt0133093", "stremio_type": "movie", "title": ""}) is None


def test_meta_from_item_maps_stremio_fields() -> None:
    meta = stremio.meta_from_item(
        {
            "imdb_id": "tt0133093",
            "stremio_type": "movie",
            "title": "The Matrix",
            "overview": "A hacker learns the truth.",
            "year": 1999,
            "poster_url": "https://image.tmdb.org/t/p/w500/matrix.jpg",
            "genres": "Action,Science Fiction",
            "confidence": 0.9,
        }
    )

    assert meta == {
        "id": "tt0133093",
        "type": "movie",
        "name": "The Matrix",
        "poster": "https://image.tmdb.org/t/p/w500/matrix.jpg",
        "posterShape": "poster",
        "description": "A hacker learns the truth.",
        "releaseInfo": "1999",
        "genres": ["Action", "Science Fiction"],
    }


def test_meta_from_item_falls_back_to_metahub_poster() -> None:
    meta = stremio.meta_from_item(
        {"imdb_id": "tt0903747", "stremio_type": "series", "title": "Breaking Bad"}
    )

    assert meta is not None
    assert meta["poster"] == "https://images.metahub.space/poster/medium/tt0903747/img"
    assert meta["type"] == "series"
    assert "description" not in meta
    assert "releaseInfo" not in meta


def test_is_future_release() -> None:
    today = date(2026, 12, 31)

    assert stremio.is_future_release("2026-12-30", today=today) is False
    assert stremio.is_future_release("2026-12-31", today=today) is False
    assert stremio.is_future_release("2027-01-01", today=today) is True
    assert stremio.is_future_release("2026", today=today) is False
    assert stremio.is_future_release("2028", today=today) is True
    assert stremio.is_future_release("", today=today) is False
    assert stremio.is_future_release(None, today=today) is False


def test_refresh_stremio_catalogs_stores_ranked_items() -> None:
    settings = Settings(stremio_catalog_limit=5, stremio_catalog_min_score=0.25)
    service, testing_session_local = _make_service(settings)

    candidates = [
        {
            "media_type": "movie",
            "media_id": 603,
            "title": "The Matrix",
            "overview": "A hacker learns the truth.",
            "release_date": "1999-03-30",
            "poster_path": "/matrix.jpg",
            "rating": 8.2,
            "genres": ["Action", "Science Fiction"],
            "sources": ["seer_recommendations"],
            "external_ids": {"tmdb": "603", "imdb": "tt0133093"},
            "recommendation_features": {"deterministic_score": 0.82},
        },
        {
            "media_type": "tv",
            "media_id": 1396,
            "title": "Breaking Bad",
            "overview": "",
            "release_date": "2008-01-20",
            "poster_path": "",
            "rating": 8.9,
            "genres": ["Drama"],
            "sources": ["seer_recommendations"],
            "external_ids": {"tmdb": "1396"},
            "recommendation_features": {"deterministic_score": 0.74},
        },
        {
            "media_type": "movie",
            "media_id": 999,
            "title": "Unknown IMDb",
            "external_ids": {"tmdb": "999"},
            "recommendation_features": {"deterministic_score": 0.6},
        },
        {
            "media_type": "movie",
            "media_id": 604,
            "title": "Low Score",
            "external_ids": {"tmdb": "604", "imdb": "tt0234215"},
            "recommendation_features": {"deterministic_score": 0.1},
        },
        {
            "media_type": "movie",
            "media_id": 605,
            "title": "Not Out Yet",
            "release_date": "2099-01-01",
            "external_ids": {"tmdb": "605", "imdb": "tt9999999"},
            "recommendation_features": {"deterministic_score": 0.7},
        },
    ]

    async def fake_prepare(user, *, shortlist_limit=None, existing_payload=None):
        return {"shortlisted_candidates": candidates}

    async def fake_list_users():
        return [{"Name": "alice", "Id": "user-1"}]

    async def fake_tmdb_get_imdb_id(media_type, media_id):
        return None

    async def fake_seer_get_imdb_id(media_type, media_id):
        return {"1396": "tt0903747"}.get(str(media_id))

    service._prepare_decision_candidates_for_user = fake_prepare  # type: ignore[method-assign]
    service.media_server = SimpleNamespace(list_users=fake_list_users)
    service.tmdb = SimpleNamespace(get_imdb_id=fake_tmdb_get_imdb_id)
    service.seer = SimpleNamespace(get_imdb_id=fake_seer_get_imdb_id)

    result = asyncio.run(service.refresh_stremio_catalogs())

    assert result["status"] == "success"
    assert result["refreshed_users"] == ["alice"]
    assert result["stored"] == 2
    assert result["skipped_missing_imdb"] == 1
    assert result["skipped_low_score"] == 1
    assert result["skipped_unreleased"] == 1

    with testing_session_local() as session:
        rows = list(session.scalars(select(StremioCatalogItem).order_by(StremioCatalogItem.rank.asc())))

    assert [(row.stremio_type, row.imdb_id) for row in rows] == [
        ("movie", "tt0133093"),
        ("series", "tt0903747"),
    ]
    assert [row.rank for row in rows] == [1, 2]
    assert rows[0].poster_url == "https://image.tmdb.org/t/p/w500/matrix.jpg"
    assert rows[1].poster_url == "https://images.metahub.space/poster/medium/tt0903747/img"
    assert rows[0].year == 1999
    assert rows[0].tmdb_id == 603


def test_refresh_stremio_catalogs_respects_disabled_setting() -> None:
    settings = Settings(stremio_catalog_enabled=False)
    service, _ = _make_service(settings)

    async def failing_list_users():
        raise AssertionError("list_users must not be called when the feature is disabled")

    service.media_server = SimpleNamespace(list_users=failing_list_users)

    result = asyncio.run(service.refresh_stremio_catalogs())

    assert result["status"] == "success"
    assert result["stored"] == 0
    assert "disabled" in result["summary"].lower()


def test_stremio_catalog_payloads_filter_blend_and_paginate() -> None:
    settings = Settings(stremio_catalog_limit=2, stremio_catalog_profiles="alice")
    service, testing_session_local = _make_service(settings)

    with testing_session_local() as session:
        session.add_all(
            [
                _catalog_item("alice", rank=1, imdb_id="tt0133093", title="The Matrix", confidence=0.9),
                _catalog_item("alice", rank=2, imdb_id="tt0234215", title="Reloaded", confidence=0.5),
                _catalog_item("bob", rank=1, imdb_id="tt0234215", title="Reloaded", confidence=0.7),
                _catalog_item("bob", rank=2, imdb_id="tt0816692", title="Interstellar", confidence=0.95),
            ]
        )
        session.commit()

    manifest = service.stremio_manifest(version="1.0.0")
    catalog_ids = {(catalog["type"], catalog["id"]) for catalog in manifest["catalogs"]}
    assert ("movie", "vanguarr-alice-movies") in catalog_ids
    assert ("series", "vanguarr-alice-shows") in catalog_ids
    assert ("movie", "vanguarr-all-movies") in catalog_ids

    alice_payload = service.stremio_catalog_payload("movie", "vanguarr-alice-movies")
    assert alice_payload is not None
    assert [meta["id"] for meta in alice_payload["metas"]] == ["tt0133093", "tt0234215"]

    household_payload = service.stremio_catalog_payload("movie", "vanguarr-all-movies")
    assert household_payload is not None
    assert [meta["id"] for meta in household_payload["metas"]] == ["tt0816692", "tt0133093"]

    skipped_payload = service.stremio_catalog_payload("movie", "vanguarr-all-movies", skip=2)
    assert skipped_payload is not None
    assert [meta["id"] for meta in skipped_payload["metas"]] == ["tt0234215"]

    empty_series_payload = service.stremio_catalog_payload("series", "vanguarr-alice-shows")
    assert empty_series_payload == {"metas": []}

    assert service.stremio_catalog_payload("movie", "vanguarr-ghost-movies") is None
    assert service.stremio_catalog_payload("series", "vanguarr-alice-movies") is None


def test_stremio_manifest_omits_household_when_disabled() -> None:
    settings = Settings(stremio_catalog_household_enabled=False, stremio_catalog_profiles="alice")
    service, testing_session_local = _make_service(settings)

    with testing_session_local() as session:
        session.add(_catalog_item("alice"))
        session.commit()

    manifest = service.stremio_manifest(version="1.0.0")
    catalog_ids = [catalog["id"] for catalog in manifest["catalogs"]]

    assert "vanguarr-all-movies" not in catalog_ids
    assert "vanguarr-alice-movies" in catalog_ids


def test_stremio_manifest_publishes_only_household_by_default() -> None:
    service, testing_session_local = _make_service(Settings())

    with testing_session_local() as session:
        session.add(_catalog_item("alice"))
        session.add(_catalog_item("bob", imdb_id="tt0816692", title="Interstellar"))
        session.commit()

    manifest = service.stremio_manifest(version="1.0.0")
    catalog_ids = [catalog["id"] for catalog in manifest["catalogs"]]

    assert catalog_ids == ["vanguarr-all-movies", "vanguarr-all-shows"]


def test_tmdb_get_imdb_id_uses_external_ids_endpoint_and_caches() -> None:
    client = TMDbClient(Settings(tmdb_api_key="test-key"))
    calls: list[tuple[str, str]] = []

    async def fake_request(method: str, path: str, **kwargs: object) -> dict[str, str]:
        calls.append((method, path))
        return {"imdb_id": "tt1234567"}

    client._request = fake_request  # type: ignore[method-assign]

    first = asyncio.run(client.get_imdb_id("movie", 603))
    second = asyncio.run(client.get_imdb_id("movie", 603))

    assert first == "tt1234567"
    assert second == "tt1234567"
    assert calls == [("GET", "/movie/603/external_ids")]


def test_seer_get_imdb_id_reads_movie_and_tv_details() -> None:
    from app.api.seer import SeerClient

    client = SeerClient(Settings(seer_base_url="http://seer.test", seer_api_key="test-key"))
    calls: list[str] = []

    async def fake_request(method: str, path: str, **kwargs: object) -> dict[str, object]:
        calls.append(path)
        if path == "/api/v1/movie/603":
            return {"imdbId": "tt0133093"}
        return {"externalIds": {"imdbId": "tt0903747"}}

    client._request = fake_request  # type: ignore[method-assign]

    assert asyncio.run(client.get_imdb_id("movie", 603)) == "tt0133093"
    assert asyncio.run(client.get_imdb_id("movie", 603)) == "tt0133093"
    assert asyncio.run(client.get_imdb_id("tv", 1396)) == "tt0903747"
    assert calls == ["/api/v1/movie/603", "/api/v1/tv/1396"]


def test_stremio_http_endpoints_serve_manifest_and_catalog() -> None:
    from fastapi.testclient import TestClient

    from app.core.db import SessionLocal, init_db
    from app.main import app

    init_db()
    username = "stremio-http-test"
    with SessionLocal() as session:
        session.query(StremioCatalogItem).filter(StremioCatalogItem.username == username).delete()
        session.add(_catalog_item(username))
        session.commit()

    try:
        with TestClient(app) as client:
            manifest_response = client.get("/stremio/manifest.json")
            assert manifest_response.status_code == 200
            manifest = manifest_response.json()
            assert manifest["resources"] == ["catalog"]
            slugs = {catalog["id"] for catalog in manifest["catalogs"]}
            assert "vanguarr-all-movies" in slugs
            assert "vanguarr-all-shows" in slugs
            assert "vanguarr-stremio-http-test-movies" not in slugs

            household_response = client.get("/stremio/catalog/movie/vanguarr-all-movies.json")
            assert household_response.status_code == 200
            household_metas = {meta["id"] for meta in household_response.json()["metas"]}
            assert "tt0133093" in household_metas

            paged_response = client.get("/stremio/catalog/movie/vanguarr-all-movies/skip=1000.json")
            assert paged_response.status_code == 200
            assert paged_response.json()["metas"] == []

            missing_response = client.get("/stremio/catalog/movie/vanguarr-nobody-movies.json")
            assert missing_response.status_code == 404

            catalogs_response = client.get("/api/stremio/catalogs")
            assert catalogs_response.status_code == 200
            assert catalogs_response.json()["count"] >= 2
    finally:
        with SessionLocal() as session:
            session.query(StremioCatalogItem).filter(StremioCatalogItem.username == username).delete()
            session.commit()
