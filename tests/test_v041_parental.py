"""BLOCKER 5: unrated and above-limit titles never reach limited Jellyfin accounts."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime
from types import SimpleNamespace
from typing import Any

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.core import library_facts, parental, viewing_merge
from app.core.db import Base
from app.core.models import LibraryFact, LibraryMedia
from app.core.services import VanguarrService
from app.core.settings import Settings

ALICE_ID = "66456a3a-4cd3-46e3-83ce-254e99d4b09a"
BOB_ID = "11111111-2222-3333-4444-555566667777"
CHILD_POLICY = {"MaxParentalRating": 13}
UNLIMITED_POLICY: dict[str, Any] = {}


class FakeJellyfin:
    def __init__(self) -> None:
        self.users = [
            {"Id": ALICE_ID, "Name": "alice", "Policy": dict(CHILD_POLICY)},
            {"Id": BOB_ID, "Name": "bob", "Policy": dict(UNLIMITED_POLICY)},
        ]
        self.user_items: dict[str, list[str]] = {ALICE_ID: [], BOB_ID: []}
        self.country = "US"

    async def list_users(self):
        return list(self.users)

    async def get_user_library_item_ids(self, user_id: str):
        return list(self.user_items.get(user_id, []))

    async def get_server_country_code(self) -> str:
        return self.country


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

    def add_title(
        self,
        item_id: str,
        *,
        title: str,
        media_type: str = "movie",
        tmdb_id: int | None = None,
        official_rating: str | None = None,
        certifications: dict[str, str] | None = None,
    ) -> None:
        payload: dict[str, Any] = {"Name": title, "Type": "Movie" if media_type == "movie" else "Series"}
        if official_rating is not None:
            payload["OfficialRating"] = official_rating
        with self.session_factory() as session:
            session.add(
                LibraryMedia(
                    source_provider="jellyfin",
                    media_server_id=item_id,
                    media_type=media_type,
                    title=title,
                    sort_title=title.lower(),
                    genres_json="[]",
                    state="available",
                    tmdb_id=tmdb_id,
                    payload_json=json.dumps(payload),
                )
            )
            if certifications is not None and tmdb_id is not None:
                title_key = f"{media_type}:{tmdb_id}"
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
                                "certifications": certifications,
                            }
                        ),
                        fetched_at=datetime(2026, 1, 1),
                        refresh_after=datetime(2099, 1, 1),
                    )
                )
            session.commit()

    def access(self, names: list[str], **kwargs: Any) -> dict[str, Any]:
        return asyncio.run(viewing_merge.build_library_access(self.service, names, **kwargs))


def test_rating_table_maps_us_and_foreign_scores_and_rejects_unrated() -> None:
    assert parental.rating_age_score("G") == 0
    assert parental.rating_age_score("PG") == 10
    assert parental.rating_age_score("PG-13") == 13
    assert parental.rating_age_score("R") == 17
    assert parental.rating_age_score("NC-17") == 18
    assert parental.rating_age_score("TV-Y7") == 7
    assert parental.rating_age_score("TV-14") == 14
    assert parental.rating_age_score("TV-MA") == 18
    assert parental.rating_age_score("15") == 15
    assert parental.rating_age_score("FSK 16") == 16
    assert parental.rating_age_score("-12") == 12
    assert parental.rating_age_score("MA15+") == 15
    for unusable in ("NR", "Not Rated", "Unrated", "N/A", "Unknown", "", None):
        assert parental.rating_age_score(unusable) is None


def test_limit_comparison_mirrors_jellyfin_and_fails_closed() -> None:
    limit = parental.parse_policy({"MaxParentalRating": 13, "MaxParentalSubRating": 0})
    assert limit["limited"] and limit["readable"]
    assert parental.rating_score_allowed(limit, 10) is True
    assert parental.rating_score_allowed(limit, 13) is True  # equal limit, sub score 0 within 0
    assert parental.rating_score_allowed(limit, 14) is False
    assert parental.rating_score_allowed(limit, 17) is False
    assert parental.rating_score_allowed(limit, None) is False  # unrated: fail closed
    unlimited = parental.parse_policy({})
    assert unlimited["limited"] is False
    assert parental.rating_score_allowed(unlimited, None) is True
    assert parental.rating_score_allowed(unlimited, 18) is True
    # Block-unrated-only limit still lets rated titles through and stops unrated ones.
    block_only = parental.parse_policy({"BlockUnratedItems": ["Movie"]})
    assert block_only["limited"] is True and block_only["allow_nothing"] is False
    assert parental.rating_score_allowed(block_only, 18) is True
    assert parental.rating_score_allowed(block_only, None) is False
    # A sub score with no main score cannot be compared: nothing allowed.
    sub_only = parental.parse_policy({"MaxParentalSubRating": 1})
    assert sub_only["allow_nothing"] is True
    assert parental.rating_score_allowed(sub_only, 0) is False
    # Only non-movie/series unrated types blocked: not a limit for suggestions.
    assert parental.parse_policy({"BlockUnratedItems": ["Music"]})["limited"] is False


def test_r_film_without_library_rating_uses_tmdb_certification_and_is_blocked_for_child(tmp_path) -> None:
    harness = Harness(tmp_path)
    # "R" only in TMDb release_dates (no Jellyfin OfficialRating on the library item).
    harness.add_title(
        "item-r", title="Violent Film", tmdb_id=501, official_rating=None, certifications={"US": "R"}
    )
    harness.add_title(
        "item-pg13", title="Teen Film", tmdb_id=502, official_rating=None, certifications={"US": "PG-13"}
    )
    harness.jf.user_items[ALICE_ID] = ["item-r", "item-pg13"]
    harness.jf.user_items[BOB_ID] = ["item-r", "item-pg13"]

    diagnostics: dict[str, Any] = {}
    access = harness.access(["alice", "bob"], diagnostics=diagnostics)
    assert access["alice"] == ["movie:502"]  # R (17) blocked, PG-13 (13) allowed at limit 13
    assert diagnostics["parental_blocked"]["alice"] == 1
    assert access["bob"] == ["movie:501", "movie:502"]  # unlimited: unaffected


def test_nr_and_unrated_titles_are_never_suggested_to_a_limited_account(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_title("item-nr", title="NR Film", tmdb_id=511, official_rating="NR", certifications={})
    harness.add_title("item-none", title="Unrated Film", tmdb_id=512, official_rating=None, certifications={})
    harness.add_title(
        "item-tvma",
        title="Adult Show",
        media_type="tv",
        tmdb_id=513,
        official_rating=None,
        certifications={"US": "TV-MA"},
    )
    harness.add_title(
        "item-tv14", title="Teen Show", media_type="tv", tmdb_id=514, official_rating=None, certifications={"US": "TV-14"}
    )
    for item in ("item-nr", "item-none", "item-tvma", "item-tv14"):
        harness.jf.user_items[ALICE_ID].append(item)
        harness.jf.user_items[BOB_ID].append(item)
    harness.jf.users[0]["Policy"] = {"MaxParentalRating": 14}

    access = harness.access(["alice", "bob"])
    # NR, no rating and TV-MA (18) are blocked; TV-14 (14) sits exactly at the limit.
    assert access["alice"] == ["tv:514"]
    assert access["bob"] == ["movie:511", "movie:512", "tv:513", "tv:514"]


def test_foreign_certification_used_when_us_missing_and_us_preferred_when_present(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.jf.country = "DE"
    # US missing, German FSK 16 only.
    harness.add_title("item-de16", title="German Sixteen", tmdb_id=521, certifications={"DE": "FSK 16"})
    harness.add_title("item-de12", title="German Twelve", tmdb_id=522, certifications={"DE": "FSK 12"})
    # US says PG (10), German says 16: US wins (preferred first).
    harness.add_title(
        "item-mixed", title="Mixed Film", tmdb_id=523, certifications={"US": "PG", "DE": "FSK 16"}
    )
    for item in ("item-de16", "item-de12", "item-mixed"):
        harness.jf.user_items[ALICE_ID].append(item)
    harness.jf.users[0]["Policy"] = {"MaxParentalRating": 12}

    assert harness.access(["alice"])["alice"] == ["movie:522", "movie:523"]

    # With the 16 limit the German-only 16 passes too.
    harness.jf.users[0]["Policy"] = {"MaxParentalRating": 16}
    assert harness.access(["alice"])["alice"] == ["movie:521", "movie:522", "movie:523"]


def test_unlimited_account_is_unaffected(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_title("item-r", title="Violent Film", tmdb_id=531, official_rating="R")
    harness.add_title("item-none", title="Unrated Film", tmdb_id=532)
    harness.jf.user_items[BOB_ID] = ["item-r", "item-none"]
    access = harness.access(["bob"])
    assert access["bob"] == ["movie:531", "movie:532"]


def test_unreadable_policy_fails_closed(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_title("item-pg", title="Safe Film", tmdb_id=541, official_rating="PG")
    harness.jf.user_items[ALICE_ID] = ["item-pg"]
    # Policy missing entirely and no policy endpoint on the client: unreadable -> nothing.
    harness.jf.users[0] = {"Id": ALICE_ID, "Name": "alice"}
    diagnostics: dict[str, Any] = {}
    assert harness.access(["alice"], diagnostics=diagnostics)["alice"] == []
    assert diagnostics["parental_policy_errors"] == ["alice"]

    # A policy endpoint that raises is unreadable too.
    class BrokenPolicyJellyfin(FakeJellyfin):
        async def get_user_policy(self, user_id: str):
            raise RuntimeError("boom")

    broken = BrokenPolicyJellyfin()
    broken.users = [{"Id": ALICE_ID, "Name": "alice"}]
    broken.user_items[ALICE_ID] = ["item-pg"]
    original = harness.service._jellyfin_client
    harness.service._jellyfin_client = lambda: broken  # type: ignore[method-assign]
    try:
        diagnostics = {}
        assert harness.access(["alice"], diagnostics=diagnostics)["alice"] == []
        assert diagnostics["parental_policy_errors"] == ["alice"]
    finally:
        harness.service._jellyfin_client = original  # type: ignore[method-assign]


def test_legacy_candidates_are_filtered_by_the_same_policy(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_title(
        "item-r", title="Violent Film", tmdb_id=551, official_rating=None, certifications={"US": "R"}
    )
    harness.add_title(
        "item-pg", title="Family Film", tmdb_id=552, official_rating=None, certifications={"US": "PG"}
    )
    # Not in the library and no facts: no usable rating -> blocked for the child.
    candidates = [
        {"media_id": 551, "media_type": "movie", "title": "Violent Film"},
        {"media_id": 552, "media_type": "movie", "title": "Family Film"},
        {"media_id": 999, "media_type": "movie", "title": "Mystery Film"},
    ]
    child = harness.jf.users[0]
    kept, blocked = asyncio.run(parental.filter_legacy_candidates(harness.service, child, candidates))
    assert [c["media_id"] for c in kept] == [552]
    assert blocked == 2

    adult = harness.jf.users[1]
    kept, blocked = asyncio.run(parental.filter_legacy_candidates(harness.service, adult, candidates))
    assert [c["media_id"] for c in kept] == [551, 552, 999]
    assert blocked == 0

    # Unreadable policy: everything withheld.
    kept, blocked = asyncio.run(
        parental.filter_legacy_candidates(harness.service, {"Id": ALICE_ID, "Name": "alice"}, candidates)
    )
    assert kept == []
    assert blocked == 3


def test_facts_store_tmdb_certifications_and_old_facts_refresh_once() -> None:
    movie_payload = {
        "id": 603,
        "release_dates": {
            "results": [
                {
                    "iso_3166_1": "US",
                    "release_dates": [{"certification": ""}, {"certification": "R"}],
                },
                {"iso_3166_1": "de", "release_dates": [{"certification": "FSK 16"}]},
            ]
        },
    }
    facts = library_facts.normalize_tmdb_facts("movie", 603, movie_payload)
    assert facts["certifications"] == {"US": "R", "DE": "FSK 16"}

    tv_payload = {
        "id": 1396,
        "content_ratings": {
            "results": [
                {"iso_3166_1": "US", "rating": "TV-MA"},
                {"iso_3166_1": "GB", "rating": "18"},
                {"iso_3166_1": "US", "rating": "TV-14"},
            ]
        },
    }
    tv_facts = library_facts.normalize_tmdb_facts("tv", 1396, tv_payload)
    assert tv_facts["certifications"] == {"US": "TV-MA", "GB": "18"}

    now = datetime(2026, 12, 31, 12, 0, 0)
    fresh = LibraryFact(
        title_key="movie:603",
        media_type="movie",
        tmdb_id=603,
        status="ok",
        facts_json=json.dumps(facts),
        fetched_at=datetime(2026, 12, 1),
        refresh_after=datetime(2099, 1, 1),
    )
    assert library_facts._due_title({"title_key": "movie:603"}, fresh, now) is False

    old = LibraryFact(
        title_key="movie:603",
        media_type="movie",
        tmdb_id=603,
        status="ok",
        facts_json=json.dumps({"title_key": "movie:603", "keywords": []}),
        fetched_at=datetime(2026, 12, 1),
        refresh_after=datetime(2099, 1, 1),
    )
    assert library_facts._due_title({"title_key": "movie:603"}, old, now) is True
