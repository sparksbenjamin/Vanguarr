import asyncio
import json
from datetime import datetime, timedelta
from types import SimpleNamespace

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from app.core import v037_reasons
from app.core.db import Base
from app.core.models import PlaybackSession, StremioCatalogItem, SuggestedMedia
from app.core.services import VanguarrService
from app.core.settings import DB_MANAGED_SETTING_FIELDS, Settings


class FakeReasonsLLM:
    def __init__(self) -> None:
        self.calls: list[dict] = []
        self.answer_fn = None
        self.empty_below: int | None = None
        self.fail = False

    async def generate_messages(self, *, messages, max_tokens=None, temperature=None, timeout_seconds=None, purpose=None):
        self.calls.append(
            {
                "messages": messages,
                "max_tokens": max_tokens,
                "temperature": temperature,
                "purpose": purpose,
            }
        )
        if self.fail:
            raise RuntimeError("model down")
        if self.empty_below is not None and int(max_tokens or 0) < self.empty_below:
            return ""
        if self.answer_fn is not None:
            return self.answer_fn(messages)
        payload = json.loads(messages[1]["content"])
        reasons = []
        for shown in payload["shown"]:
            reasons.append(
                {
                    "id": shown["id"],
                    "reason": 'Because you liked "Heat"',
                    "based_on_titles": ["Heat"],
                }
            )
        return json.dumps({"reasons": reasons})


class Harness:
    def __init__(self, tmp_path, **overrides) -> None:
        tmp_path.mkdir(parents=True, exist_ok=True)
        values = {
            "data_dir": tmp_path / "data",
            "profiles_dir": tmp_path / "profiles",
            "logs_dir": tmp_path / "logs",
            "log_file": tmp_path / "logs" / "vanguarr.log",
            "timezone": "America/New_York",
            "list_reasons_enabled": True,
            "llm_provider": "ollama",
            "llm_model": "cub",
        }
        values.update(overrides)
        self.settings = Settings(**values)
        self.engine = create_engine(f"sqlite:///{tmp_path / 'vanguarr.db'}", connect_args={"check_same_thread": False})
        Base.metadata.create_all(bind=self.engine)
        self.session_factory = sessionmaker(bind=self.engine, autoflush=False, autocommit=False, expire_on_commit=False)
        self.llm = FakeReasonsLLM()
        self.service = VanguarrService(
            settings=self.settings,
            media_server=SimpleNamespace(),
            seer=SimpleNamespace(),
            tmdb=SimpleNamespace(enabled=False),
            llm=self.llm,
            session_factory=self.session_factory,
        )
        self._seed()

    def _seed(self) -> None:
        with self.session_factory() as session:
            session.add_all(
                [
                    SuggestedMedia(
                        jellyfin_user_id="alex-id",
                        username="alex",
                        rank=1,
                        media_type="movie",
                        title="Heat 2",
                        overview="A crew plans another heist.",
                        production_year=2026,
                        score=1.2,
                        reasoning="matches themes from your viewing",
                        payload_json=json.dumps(
                            {
                                "title_key": "movie:2",
                                "recipe": {
                                    "reasons": ["matches themes from your viewing", "popular on TMDb"],
                                    "group_contributions": {"content": 1.2, "crowd": 0.4},
                                },
                            }
                        ),
                    ),
                    SuggestedMedia(
                        jellyfin_user_id="alex-id",
                        username="alex",
                        rank=1,
                        media_type="tv",
                        title="Crime Show",
                        overview="A crew drama.",
                        production_year=2025,
                        score=1.1,
                        reasoning="recommended from titles you watched",
                        payload_json=json.dumps(
                            {
                                "title_key": "tv:10",
                                "recipe": {
                                    "reasons": ["recommended from titles you watched"],
                                    "group_contributions": {"related": 1.0},
                                },
                            }
                        ),
                    ),
                    StremioCatalogItem(
                        username="alex",
                        rank=1,
                        stremio_type="movie",
                        media_type="movie",
                        imdb_id="tt2",
                        tmdb_id=2,
                        title="Heat 2",
                        overview="A crew plans another heist.",
                        year=2026,
                        payload_json=json.dumps({"title_key": "movie:2", "scoring_version": "v041_recipe"}),
                    ),
                    PlaybackSession(
                        source="playback_reporting",
                        source_key="heat-watch",
                        username="alex",
                        item_id="item-1",
                        item_type="Movie",
                        kind="movie",
                        title="Heat",
                        started_at=datetime(2025, 12, 1, 20, 0, 0),
                        duration_seconds=6000,
                    ),
                    PlaybackSession(
                        source="playback_reporting",
                        source_key="bob-watch",
                        username="bob",
                        item_id="item-2",
                        item_type="Movie",
                        kind="movie",
                        title="Bob Secret",
                        started_at=datetime(2025, 12, 1, 20, 0, 0),
                        duration_seconds=6000,
                    ),
                ]
            )
            session.commit()

    def run(self):
        return asyncio.run(self.service.run_list_reasons(now=datetime(2026, 1, 10, 0, 0, 0)))

    def suggested(self) -> list[SuggestedMedia]:
        with self.session_factory() as session:
            return list(session.scalars(select(SuggestedMedia).order_by(SuggestedMedia.media_type.asc())))

    def stremio(self) -> list[StremioCatalogItem]:
        with self.session_factory() as session:
            return list(session.scalars(select(StremioCatalogItem)))


def test_list_reasons_decorates_only_and_keeps_order_membership(tmp_path) -> None:
    harness = Harness(tmp_path)
    before = [(row.id, row.rank, row.media_type, row.title, row.score) for row in harness.suggested()]
    result = harness.run()
    assert result["status"] == "success"
    assert result["detail"]["decorated"] == 2
    assert len(harness.llm.calls) == 1
    call = harness.llm.calls[0]
    assert call["max_tokens"] == 4000 and call["purpose"] is None

    after = harness.suggested()
    assert [(row.id, row.rank, row.media_type, row.title, row.score) for row in after] == before
    assert all(row.reasoning == 'Because you liked "Heat"' for row in after)
    stremio = harness.stremio()
    assert len(stremio) == 1
    payload = json.loads(stremio[0].payload_json)
    assert payload["reason"] == 'Because you liked "Heat"'
    # Payload identity/rank is untouched; only the reason field was added.
    assert payload["title_key"] == "movie:2" and payload["scoring_version"] == "v041_recipe"

    prompt = json.loads(call["messages"][1]["content"])
    assert prompt["watched_titles"] == ["Heat"]
    assert "bob" not in json.dumps(prompt).casefold()
    assert "Bob Secret" not in json.dumps(prompt)
    for shown in prompt["shown"]:
        assert "score_parts" in shown and "code_reason" in shown
        assert "rank" not in shown


def test_list_reasons_rejects_unwatched_quoted_or_leaking_reasons(tmp_path) -> None:
    harness = Harness(tmp_path)

    def wrong_title(messages):
        payload = json.loads(messages[1]["content"])
        return json.dumps(
            {
                "reasons": [
                    {
                        "id": shown["id"],
                        "reason": 'Because you liked "Not Watched"',
                        "based_on_titles": ["Not Watched"],
                    }
                    for shown in payload["shown"]
                ]
            }
        )

    harness.llm.answer_fn = wrong_title
    result = harness.run()
    assert result["status"] == "success"
    assert result["detail"]["decorated"] == 0
    # Existing code-made reasons remain untouched on a failed check.
    assert {row.reasoning for row in harness.suggested()} == {
        "matches themes from your viewing",
        "recommended from titles you watched",
    }

    # A quoted title outside own history is rejected even when based_on claims a watched title.
    def quoted_unwatched(messages):
        payload = json.loads(messages[1]["content"])
        return json.dumps(
            {
                "reasons": [
                    {
                        "id": shown["id"],
                        "reason": 'Because you liked "Not Watched"',
                        "based_on_titles": ["Heat"],
                    }
                    for shown in payload["shown"]
                ]
            }
        )

    harness.llm.answer_fn = quoted_unwatched
    harness.run()
    assert {row.reasoning for row in harness.suggested()} == {
        "matches themes from your viewing",
        "recommended from titles you watched",
    }

    # Household/family leakage and another user's name are rejected.
    for leak in ("Your kids watched Heat", "Because bob watched Heat"):
        def leaking(messages, text=leak):
            payload = json.loads(messages[1]["content"])
            return json.dumps(
                {
                    "reasons": [
                        {"id": shown["id"], "reason": text, "based_on_titles": ["Heat"]}
                        for shown in payload["shown"]
                    ]
                }
            )

        harness.llm.answer_fn = leaking
        harness.run()
        assert {row.reasoning for row in harness.suggested()} == {
            "matches themes from your viewing",
            "recommended from titles you watched",
        }


def test_list_reasons_empty_answer_retries_at_double_limit_and_logs(tmp_path, caplog) -> None:
    harness = Harness(tmp_path)
    harness.llm.empty_below = 6000
    result = harness.run()
    assert result["status"] == "success"
    assert [call["max_tokens"] for call in harness.llm.calls] == [4000, 8000]
    assert "limit too small" in caplog.text
    assert all(row.reasoning == 'Because you liked "Heat"' for row in harness.suggested())


def test_list_reasons_off_or_model_down_keeps_code_reasons(tmp_path) -> None:
    assert Settings().list_reasons_enabled is False
    field = next(f for f in DB_MANAGED_SETTING_FIELDS if f.key == "list_reasons_enabled")
    assert field.group == "List Reasons" and field.input_type == "checkbox"

    off = Harness(tmp_path / "off", list_reasons_enabled=False)
    result = off.run()
    assert result["status"] == "disabled"
    assert off.llm.calls == []
    assert {row.reasoning for row in off.suggested()} == {
        "matches themes from your viewing",
        "recommended from titles you watched",
    }

    down = Harness(tmp_path / "down")
    down.llm.fail = True
    down.run()
    assert {row.reasoning for row in down.suggested()} == {
        "matches themes from your viewing",
        "recommended from titles you watched",
    }


def test_list_reasons_code_fallback_when_reason_empty(tmp_path) -> None:
    harness = Harness(tmp_path)
    with harness.session_factory() as session:
        row = session.scalar(select(SuggestedMedia).where(SuggestedMedia.title == "Crime Show"))
        row.reasoning = ""
        row.payload_json = json.dumps(
            {
                "title_key": "tv:10",
                "recipe": {
                    "reasons": [],
                    "group_contributions": {"related": 1.0},
                },
            }
        )
        session.commit()
    harness.llm.answer_fn = lambda messages: json.dumps({"reasons": []})
    harness.run()
    rows = {row.title: row for row in harness.suggested()}
    assert rows["Crime Show"].reasoning
    assert "Available" in rows["Crime Show"].reasoning or "Recommended" in rows["Crime Show"].reasoning
