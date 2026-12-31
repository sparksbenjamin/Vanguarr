"""Per-person list refresh reads only that person from Jellyfin; Profile Architect refreshes once."""

from __future__ import annotations

import asyncio
from datetime import datetime
from types import SimpleNamespace

from test_v041_lists import ALICE_ID, BOB_ID, MOVIE_OWNED, Harness, fake_scorer

from app.core import v041_lists

CAROL_ID = "22222222-3333-4444-5555-666677778888"
MOVIE_TWO = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"


def _bare(user_id: str) -> str:
    return user_id.replace("-", "")


def _three_user_harness(tmp_path) -> Harness:
    harness = Harness(tmp_path)
    harness.jf.users.append({"Id": CAROL_ID, "Name": "carol", "Policy": {}})
    harness.jf.user_items[CAROL_ID] = []
    harness.jf.history[CAROL_ID] = []
    harness.add_library_item(MOVIE_OWNED, title="The Matrix", tmdb_id=603, imdb_id="tt0133093")
    harness.add_library_item(MOVIE_TWO, title="Heat", tmdb_id=949, imdb_id="tt0113277")
    harness.jf.user_items[ALICE_ID] = [MOVIE_OWNED]
    harness.jf.user_items[BOB_ID] = [MOVIE_OWNED, MOVIE_TWO]
    harness.jf.user_items[CAROL_ID] = [MOVIE_TWO]
    harness.add_session(source_key="pr:a", username="alice", item_id=MOVIE_OWNED)
    harness.add_session(source_key="pr:b", username="bob", item_id=MOVIE_TWO)
    harness.add_session(source_key="pr:c", username="carol", item_id=MOVIE_TWO)
    harness.complete_fill()
    return harness


def test_one_person_refresh_reads_only_that_person_from_jellyfin(tmp_path) -> None:
    harness = _three_user_harness(tmp_path)
    access_calls: list[str] = []
    history_calls: list[str] = []
    original_access = harness.jf.get_user_library_item_ids
    original_history = harness.jf.get_played_history_full

    async def record_access(user_id: str):
        access_calls.append(str(user_id))
        return await original_access(user_id)

    async def record_history(user_id: str):
        history_calls.append(str(user_id))
        return await original_history(user_id)

    harness.jf.get_user_library_item_ids = record_access  # type: ignore[method-assign]
    harness.jf.get_played_history_full = record_history  # type: ignore[method-assign]

    scorer = fake_scorer({"movie": [{"title_key": "movie:603", "title": "The Matrix", "score": 1.0, "rank": 1}]})
    result = asyncio.run(
        v041_lists.refresh_v041_lists(harness.service, usernames=["alice"], scorer=scorer)
    )
    assert result["status"] == "success"
    # Only alice is read from Jellyfin: no access or played-history requests for bob or carol.
    assert [call.replace("-", "") for call in access_calls] == [_bare(ALICE_ID)]
    assert [call.replace("-", "") for call in history_calls] == [_bare(ALICE_ID)]
    assert [call["username"] for call in scorer.calls] == ["alice"]
    # Household context still comes from the local sessions of the other people.
    assert set(scorer.calls[0]["input"]["household"]) == {"bob", "carol"}

    # An all-users refresh reads every person, once each (access reads batched by F2).
    access_calls.clear()
    history_calls.clear()
    scorer.calls.clear()
    result = asyncio.run(v041_lists.refresh_v041_lists(harness.service, scorer=scorer))
    assert result["status"] == "success"
    assert sorted(call.replace("-", "") for call in access_calls) == sorted(
        [_bare(ALICE_ID), _bare(BOB_ID), _bare(CAROL_ID)]
    )
    assert sorted(call.replace("-", "") for call in history_calls) == sorted(
        [_bare(ALICE_ID), _bare(BOB_ID), _bare(CAROL_ID)]
    )
    assert {call["username"] for call in scorer.calls} == {"alice", "bob", "carol"}


def test_profile_architect_does_one_recipe_refresh_at_the_end(tmp_path, monkeypatch) -> None:
    harness = _three_user_harness(tmp_path)
    my_users = [dict(user) for user in harness.jf.users]

    class ProfileMediaServer:
        async def list_users(self):
            return [dict(user) for user in my_users]

        async def get_playback_history(self, user_id: str, limit: int | None) -> list[dict]:
            return []

        async def get_favorite_items(self, user_id: str) -> list[dict]:
            return []

    async def fake_compose_profile(
        username: str,
        history: list[dict],
        *,
        favorite_items: list[dict] | None = None,
        existing_payload: dict | None = None,
        peer_payload_overrides: dict | None = None,
        progress_callback=None,
    ):
        return {"username": username, "profile_state": "ready", "summary_block": "s"}, []

    harness.service.media_server = ProfileMediaServer()
    harness.service._compose_profile_payload = fake_compose_profile  # type: ignore[method-assign]

    refreshes: list[dict] = []

    async def fake_refresh_lists_for(service, *, username=None, usernames=None, trigger="manual", **kwargs):
        refreshes.append({"username": username, "usernames": usernames, "trigger": trigger})
        return {"status": "success"}

    monkeypatch.setattr(v041_lists, "refresh_lists_for", fake_refresh_lists_for)
    assert v041_lists.recipe_owns_lists(harness.service) is True

    result = asyncio.run(harness.service.run_profile_architect())
    assert result["status"] == "success"
    # One refresh at the end for all profiled people, not one per person.
    assert refreshes == [{"username": None, "usernames": None, "trigger": "profile_architect"}]
    assert "refreshed 3 suggestion snapshot(s)" in result["summary"]

    # A single-user Profile Architect run refreshes only that person, still once.
    refreshes.clear()
    result = asyncio.run(harness.service.run_profile_architect("alice"))
    assert refreshes == [{"username": None, "usernames": ["alice"], "trigger": "profile_architect"}]
    assert "refreshed 1 suggestion snapshot(s)" in result["summary"]
