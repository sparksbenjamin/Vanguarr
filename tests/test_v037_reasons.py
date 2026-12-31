import asyncio
import json
from datetime import datetime, timedelta
from types import SimpleNamespace

from sqlalchemy import create_engine, delete, select
from sqlalchemy.orm import sessionmaker

from app.core import v037_reasons
from app.core.db import Base
from app.core.models import LibraryFact, LibraryMedia, ListReasonCache, PlaybackSession, StremioCatalogItem, SuggestedMedia
from app.core.services import VanguarrService
from app.core.settings import DB_MANAGED_SETTING_FIELDS, Settings
from app.core.v041_scoring import title_key_for

GOOD_REASON = "Because you watched Heat: it shares the same crime themes."


class FakeReasonsLLM:
    def __init__(self) -> None:
        self.calls: list[dict] = []
        self.answer_fn = None
        self.empty_below: int | None = None
        self.fail = False
        self.delay = 0.0
        self.active = 0
        self.max_active = 0

    async def generate_messages(self, *, messages, max_tokens=None, temperature=None, timeout_seconds=None, purpose=None):
        self.calls.append(
            {
                "messages": messages,
                "max_tokens": max_tokens,
                "temperature": temperature,
                "purpose": purpose,
            }
        )
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            if self.delay:
                await asyncio.sleep(self.delay)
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
                        "reason": GOOD_REASON,
                        "based_on_titles": ["Heat"],
                    }
                )
            return json.dumps({"reasons": reasons})
        finally:
            self.active -= 1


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
                        runtime_seconds=6000,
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
                        runtime_seconds=6000,
                    ),
                ]
            )
            session.commit()

    def add_library(self, item_id, title, media_type="movie", tmdb_id=None, facts=None, genres=None):
        title_key = title_key_for(media_type=media_type, tmdb_id=tmdb_id, title=title)
        with self.session_factory() as session:
            session.add(
                LibraryMedia(
                    source_provider="jellyfin",
                    media_server_id=item_id,
                    media_type=media_type,
                    title=title,
                    sort_title=title.lower(),
                    genres_json=json.dumps(genres or []),
                    state="available",
                    tmdb_id=tmdb_id,
                )
            )
            if facts is not None:
                session.add(
                    LibraryFact(
                        title_key=title_key,
                        media_type=media_type,
                        tmdb_id=tmdb_id,
                        status="ok",
                        facts_json=json.dumps(facts),
                    )
                )
            session.commit()

    def add_session(self, *, key, username="alex", kind="movie", title="", series_name="", item_id="", series_id="", started_at=None, duration=6000, runtime=6000):
        with self.session_factory() as session:
            session.add(
                PlaybackSession(
                    source="playback_reporting",
                    source_key=key,
                    username=username,
                    item_id=item_id,
                    series_id=series_id,
                    item_type="Movie" if kind == "movie" else "Episode",
                    kind=kind,
                    title=title,
                    series_name=series_name,
                    started_at=started_at or datetime(2025, 12, 1, 20, 0, 0),
                    duration_seconds=duration,
                    runtime_seconds=runtime,
                )
            )
            session.commit()

    def clear_sessions(self, username=None) -> None:
        with self.session_factory() as session:
            query = delete(PlaybackSession)
            if username is not None:
                query = query.where(PlaybackSession.username == username)
            session.execute(query)
            session.commit()

    def clear_reason_cache(self) -> None:
        with self.session_factory() as session:
            session.execute(delete(ListReasonCache))
            session.commit()

    def run(self, now=None):
        return asyncio.run(
            self.service.run_list_reasons(now=now or datetime(2026, 1, 10, 0, 0, 0))
        )

    def suggested(self) -> list[SuggestedMedia]:
        with self.session_factory() as session:
            return list(session.scalars(select(SuggestedMedia).order_by(SuggestedMedia.media_type.asc())))

    def stremio(self) -> list[StremioCatalogItem]:
        with self.session_factory() as session:
            return list(session.scalars(select(StremioCatalogItem)))


def _prompt(call):
    return json.loads(call["messages"][1]["content"])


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
    assert all(row.reasoning == GOOD_REASON for row in after)
    stremio = harness.stremio()
    assert len(stremio) == 1
    payload = json.loads(stremio[0].payload_json)
    assert payload["reason"] == GOOD_REASON
    assert payload["title_key"] == "movie:2" and payload["scoring_version"] == "v041_recipe"

    prompt = _prompt(call)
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
                        "reason": "Because you watched Not Watched: it is a crime film.",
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
    assert {row.reasoning for row in harness.suggested()} == {
        "matches themes from your viewing",
        "recommended from titles you watched",
    }

    def quoted_unwatched(messages):
        payload = json.loads(messages[1]["content"])
        return json.dumps(
            {
                "reasons": [
                    {
                        "id": shown["id"],
                        "reason": 'Because you watched Heat: like "Not Watched".',
                        "based_on_titles": ["Heat"],
                    }
                    for shown in payload["shown"]
                ]
            }
        )

    harness.clear_reason_cache()
    harness.llm.answer_fn = quoted_unwatched
    harness.run()
    assert {row.reasoning for row in harness.suggested()} == {
        "matches themes from your viewing",
        "recommended from titles you watched",
    }

    for leak in (
        "Because you watched Heat: your kids watched it.",
        "Because you watched Heat: because bob watched it.",
    ):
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

        harness.clear_reason_cache()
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
    assert all(row.reasoning == GOOD_REASON for row in harness.suggested())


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
    assert "Available" in rows["Crime Show"].reasoning or "Because you watched" in rows["Crime Show"].reasoning


def test_relevance_offers_drivers_and_most_watched_recent_not_alphabet(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.clear_sessions("alex")
    harness.add_library(
        "franchise-item", "A Franchise Hit", tmdb_id=11,
        facts={"collection_id": 77, "collection_name": "Heat Collection", "genres": ["Thriller"], "keywords": ["heist"]},
    )
    harness.add_library(
        "heat2-item", "Heat 2", tmdb_id=2,
        facts={"collection_id": 77, "collection_name": "Heat Collection", "genres": ["Thriller"], "keywords": ["heist"]},
    )
    with harness.session_factory() as session:
        row = session.scalar(select(SuggestedMedia).where(SuggestedMedia.title == "Heat 2"))
        row.reasoning = "Same franchise as A Franchise Hit"
        row.payload_json = json.dumps(
            {
                "title_key": "movie:2",
                "recipe": {
                    "reasons": ["Same franchise as A Franchise Hit"],
                    "group_contributions": {"content": 1.0},
                },
            }
        )
        session.commit()
    base = datetime(2024, 1, 1, 20, 0, 0)
    harness.add_session(key="a-franchise", item_id="franchise-item", title="A Franchise Hit", started_at=base)
    for pos in range(65):
        harness.add_session(
            key=f"zeta-{pos}",
            item_id=f"zeta-{pos}",
            title=f"Zeta Film {pos:02d}",
            started_at=base + timedelta(days=pos + 1),
        )
    # Rewatched title older than the newest Zetas must still rank high by watch count.
    harness.add_session(key="rewatch-1", item_id="rewatch", title="Zeta Rewatched", started_at=base)
    harness.add_session(key="rewatch-2", item_id="rewatch", title="Zeta Rewatched", started_at=base + timedelta(days=1))
    harness.add_session(key="rewatch-3", item_id="rewatch", title="Zeta Rewatched", started_at=base + timedelta(days=2))
    harness.llm.answer_fn = lambda messages: json.dumps({"reasons": []})
    harness.run()
    prompt = _prompt(harness.llm.calls[0])
    assert len(prompt["watched_titles"]) == 60
    assert "A Franchise Hit" in prompt["watched_titles"]
    assert "Zeta Rewatched" in prompt["watched_titles"]
    assert "Zeta Film 64" in prompt["watched_titles"]
    # Most-watched before a single watch, even if that single watch is newer.
    assert prompt["watched_titles"].index("Zeta Rewatched") < prompt["watched_titles"].index("Zeta Film 64")
    heat2 = next(shown for shown in prompt["shown"] if shown["id"] == "movie:2")
    assert heat2["driving_watched_titles"][0] == "A Franchise Hit"
    assert heat2["watched_titles"][0] == "A Franchise Hit"


def test_hardly_watched_titles_are_not_offered_or_accepted(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_session(key="brief", item_id="brief", title="Brief Film", duration=600, runtime=6000)
    harness.add_session(key="long", item_id="long", title="Long Film", duration=3000, runtime=6000)
    harness.add_session(
        key="one-ep", kind="episode", item_id="one-ep-1", series_id="one-show",
        title="Ep 1", series_name="One Ep Show", duration=3000, runtime=3000,
    )
    harness.add_session(
        key="two-ep-1", kind="episode", item_id="two-ep-1", series_id="two-show",
        title="Ep 1", series_name="Two Ep Show", duration=3000, runtime=3000,
    )
    harness.add_session(
        key="two-ep-2", kind="episode", item_id="two-ep-2", series_id="two-show",
        title="Ep 2", series_name="Two Ep Show", duration=3000, runtime=3000,
    )
    harness.llm.answer_fn = lambda messages: json.dumps({"reasons": []})
    harness.run()
    prompt = _prompt(harness.llm.calls[0])
    assert "Heat" in prompt["watched_titles"]
    assert "Long Film" in prompt["watched_titles"]
    assert "Two Ep Show" in prompt["watched_titles"]
    assert "Brief Film" not in prompt["watched_titles"]
    assert "One Ep Show" not in prompt["watched_titles"]

    def names_brief(messages):
        payload = json.loads(messages[1]["content"])
        return json.dumps(
            {
                "reasons": [
                    {
                        "id": shown["id"],
                        "reason": "Because you watched Brief Film: crime themes.",
                        "based_on_titles": ["Brief Film"],
                    }
                    for shown in payload["shown"]
                ]
            }
        )

    harness.llm.answer_fn = names_brief
    result = harness.run()
    assert result["detail"]["decorated"] == 0
    assert {row.reasoning for row in harness.suggested()} == {
        "matches themes from your viewing",
        "recommended from titles you watched",
    }


def test_empty_history_never_claims_watching_or_liking(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.clear_sessions()

    def claims_enjoy(messages):
        payload = json.loads(messages[1]["content"])
        return json.dumps(
            {
                "reasons": [
                    {
                        "id": shown["id"],
                        "reason": "Because you already enjoy great crime stories.",
                        "based_on_titles": [],
                    }
                    for shown in payload["shown"]
                ]
            }
        )

    harness.llm.answer_fn = claims_enjoy
    result = harness.run()
    assert result["detail"]["decorated"] == 0
    assert {row.reasoning for row in harness.suggested()} == {
        "matches themes from your viewing",
        "recommended from titles you watched",
    }
    prompt = _prompt(harness.llm.calls[0])
    assert prompt["watched_titles"] == []
    assert all(shown["watched_titles"] == [] for shown in prompt["shown"])
    assert all("genres" in shown for shown in prompt["shown"])
    assert "NEVER claim" in harness.llm.calls[0]["messages"][0]["content"]
    assert "say what the title is" in harness.llm.calls[0]["messages"][0]["content"]
    assert result["detail"]["rejections"].get("empty_history_claim", 0) >= 1

    def popular_boilerplate(messages):
        payload = json.loads(messages[1]["content"])
        return json.dumps(
            {
                "reasons": [
                    {
                        "id": shown["id"],
                        "reason": "Popular in the household and a TMDb favorite.",
                        "based_on_titles": [],
                    }
                    for shown in payload["shown"]
                ]
            }
        )

    harness.clear_reason_cache()
    harness.llm.answer_fn = popular_boilerplate
    result = harness.run()
    assert result["detail"]["decorated"] == 0
    assert result["detail"]["rejections"].get("popular_boilerplate") == 2
    assert {row.reasoning for row in harness.suggested()} == {
        "matches themes from your viewing",
        "recommended from titles you watched",
    }

    def describes_title(messages):
        payload = json.loads(messages[1]["content"])
        return json.dumps(
            {
                "reasons": [
                    {
                        "id": shown["id"],
                        "reason": "A 2024 crime drama about a crew planning a heist.",
                        "based_on_titles": [],
                    }
                    for shown in payload["shown"]
                ]
            }
        )

    harness.clear_reason_cache()
    harness.llm.answer_fn = describes_title
    result = harness.run()
    assert result["detail"]["decorated"] == 2
    assert all(
        row.reasoning == "A 2024 crime drama about a crew planning a heist."
        for row in harness.suggested()
    )


def test_unquoted_library_titles_checked_but_shown_franchise_words_allowed(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_library("secret-item", "Secret Library Film")
    harness.add_library("dune-item", "Dune")
    harness.add_library("dune2-item", "Dune Part Two")
    with harness.session_factory() as session:
        session.add(
            SuggestedMedia(
                jellyfin_user_id="alex-id",
                username="alex",
                rank=2,
                media_type="movie",
                title="Dune Part Two",
                overview="Desert sequel.",
                production_year=2024,
                score=1.0,
                reasoning="Because you watched Heat",
                payload_json=json.dumps(
                    {
                        "title_key": "movie:77",
                        "recipe": {"reasons": ["Because you watched Heat"], "group_contributions": {"related": 1.0}},
                    }
                ),
            )
        )
        session.commit()

    def mixed(messages):
        payload = json.loads(messages[1]["content"])
        out = []
        for shown in payload["shown"]:
            if shown["title"] == "Dune Part Two":
                reason = "Because you watched Heat: Dune Part Two continues Dune."
            else:
                reason = "Because you watched Heat: it resembles Secret Library Film."
            out.append({"id": shown["id"], "reason": reason, "based_on_titles": ["Heat"]})
        return json.dumps({"reasons": out})

    harness.llm.answer_fn = mixed
    result = harness.run()
    rows = {row.title: row for row in harness.suggested()}
    assert rows["Dune Part Two"].reasoning == "Because you watched Heat: Dune Part Two continues Dune."
    assert rows["Heat 2"].reasoning == "matches themes from your viewing"
    assert rows["Crime Show"].reasoning == "recommended from titles you watched"
    assert result["detail"]["decorated"] == 1


def test_style_lead_length_no_ratings_and_household_rules(tmp_path) -> None:
    validate = v037_reasons.validate_reason
    history = ["Heat"]
    shown = "Heat 2"
    library = ["Secret Library Film", "Dune", "Dune Part Two"]
    assert validate(
        {"reason": "Because you watched Heat: same crime themes.", "based_on_titles": ["Heat"]},
        history_titles=history, library_titles=library, shown_title=shown,
    ) == ("Because you watched Heat: same crime themes.", ["Heat"])
    # 110 characters maximum.
    too_long = "Because you watched Heat: " + ("x" * 110)
    assert len(too_long) > 110
    assert validate(
        {"reason": too_long, "based_on_titles": ["Heat"]},
        history_titles=history, library_titles=library, shown_title=shown,
    ) is None
    # Never vote counts or ratings.
    for bad in (
        "Because you watched Heat: rated 8.4 with 11,350 votes.",
        "Because you watched Heat: an 8.4/10 crime film.",
    ):
        assert validate(
            {"reason": bad, "based_on_titles": ["Heat"]},
            history_titles=history, library_titles=library, shown_title=shown,
        ) is None
    # Must lead with the watched title.
    assert validate(
        {"reason": "You will like it because you watched Heat.", "based_on_titles": ["Heat"]},
        history_titles=history, library_titles=library, shown_title=shown,
    ) is None
    # Household boilerplate not allowed when a watched title is available.
    for bad in ("Popular in the household.", "Because you watched Heat: popular in the household."):
        assert validate(
            {"reason": bad, "based_on_titles": ["Heat"]},
            history_titles=history, library_titles=library, shown_title=shown,
        ) is None
    # Unquoted library title not offered/shown/franchise word rejects; franchise word of shown is fine.
    assert validate(
        {"reason": "Because you watched Heat: Secret Library Film is similar.", "based_on_titles": ["Heat"]},
        history_titles=history, library_titles=library, shown_title=shown,
    ) is None
    assert validate(
        {"reason": "Because you watched Heat: Dune Part Two continues Dune.", "based_on_titles": ["Heat"]},
        history_titles=history, library_titles=library, shown_title="Dune Part Two",
    ) is not None
    # Empty history may not claim watching or liking.
    for bad in (
        "Because you already enjoy crime stories.",
        "You liked Heat.",
        "Because you watched Heat: crime themes.",
    ):
        assert validate(
            {"reason": bad, "based_on_titles": []},
            history_titles=[], library_titles=library, shown_title=shown,
        ) is None
    assert validate(
        {"reason": "Popular in the household.", "based_on_titles": []},
        history_titles=[], library_titles=library, shown_title=shown,
    ) is None
    assert validate(
        {"reason": "A 2024 crime drama about a crew planning a heist.", "based_on_titles": []},
        history_titles=[], library_titles=library, shown_title=shown,
    ) is not None


def test_rejection_counts_by_reason_are_returned_and_logged(tmp_path, caplog) -> None:
    harness = Harness(tmp_path)

    def mixed_bad(messages):
        payload = json.loads(messages[1]["content"])
        out = []
        for shown in payload["shown"]:
            if shown["title"] == "Heat 2":
                reason = "Because you watched Heat: " + ("x" * 100)
            else:
                reason = "Because you watched Heat: rated 8.4 with 11,350 votes."
            out.append({"id": shown["id"], "reason": reason, "based_on_titles": ["Heat"]})
        return json.dumps({"reasons": out})

    harness.llm.answer_fn = mixed_bad
    result = harness.run()
    assert result["detail"]["decorated"] == 0
    assert result["detail"]["rejections"] == {
        "too_long": 1,
        "rating_or_votes": 1,
    }
    assert "List reasons rejection counts" in caplog.text
    assert "too_long" in caplog.text and "rating_or_votes" in caplog.text


def test_reason_cache_skips_unchanged_titles_and_asks_for_new_or_changed(tmp_path) -> None:
    harness = Harness(tmp_path)
    first = harness.run()
    assert first["detail"]["decorated"] == 2
    assert first["detail"]["cached"] == 0
    assert len(harness.llm.calls) == 1

    second = harness.run()
    assert second["detail"]["decorated"] == 2
    assert second["detail"]["cached"] == 2
    assert len(harness.llm.calls) == 1
    assert all(row.reasoning == GOOD_REASON for row in harness.suggested())

    with harness.session_factory() as session:
        session.add(
            SuggestedMedia(
                jellyfin_user_id="alex-id",
                username="alex",
                rank=2,
                media_type="tv",
                title="New Show",
                overview="A new mystery.",
                production_year=2026,
                score=1.0,
                reasoning="Available in your library",
                payload_json=json.dumps({"title_key": "tv:99", "recipe": {"reasons": []}}),
            )
        )
        session.commit()
    third = harness.run()
    assert third["detail"]["decorated"] == 3
    assert third["detail"]["cached"] == 2
    assert len(harness.llm.calls) == 2

    with harness.session_factory() as session:
        row = session.scalar(select(SuggestedMedia).where(SuggestedMedia.title == "Heat 2"))
        row.overview = "Changed overview about a crew."
        session.commit()
    fourth = harness.run()
    assert fourth["detail"]["decorated"] == 3
    assert fourth["detail"]["cached"] == 2
    assert len(harness.llm.calls) == 3


def test_runs_at_most_three_accounts_in_parallel(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.clear_sessions()
    with harness.session_factory() as session:
        session.execute(delete(SuggestedMedia))
        session.execute(delete(StremioCatalogItem))
        for pos in range(5):
            session.add(
                SuggestedMedia(
                    jellyfin_user_id=f"user-{pos}",
                    username=f"user{pos}",
                    rank=1,
                    media_type="movie",
                    title=f"Movie {pos}",
                    overview="A crime drama about a crew.",
                    production_year=2024,
                    score=1.0,
                    reasoning="Available in your library",
                    payload_json=json.dumps(
                        {"title_key": f"movie:{500 + pos}", "recipe": {"reasons": []}}
                    ),
                )
            )
        session.commit()

    def describes(messages):
        payload = json.loads(messages[1]["content"])
        return json.dumps(
            {
                "reasons": [
                    {
                        "id": shown["id"],
                        "reason": "A 2024 crime drama about a crew planning a heist.",
                        "based_on_titles": [],
                    }
                    for shown in payload["shown"]
                ]
            }
        )

    harness.llm.answer_fn = describes
    harness.llm.delay = 0.05
    result = harness.run()
    assert result["detail"]["users"] == 5
    assert result["detail"]["decorated"] == 5
    assert harness.llm.max_active <= 3
    assert harness.llm.max_active >= 2


def test_builtin_watched_title_parser_handles_all_built_in_reasons() -> None:
    parse = v037_reasons._builtin_watched_title
    assert parse("Same franchise as Heat") == "Heat"
    assert parse("Because you watched The Pitt") == "The Pitt"
    assert parse("With Al Pacino from Heat") == "Heat"
    assert parse("From the creator of The Pitt") == "The Pitt"
    assert parse("Popular in the household") == ""
    assert parse("Available in your library") == ""


def test_model_takes_the_watched_title_the_builtin_reason_chose(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_session(
        key="other-film-watch",
        item_id="other-film-item",
        title="Other Film",
        started_at=datetime(2025, 11, 1, 20, 0, 0),
    )
    with harness.session_factory() as session:
        heat2 = session.scalar(select(SuggestedMedia).where(SuggestedMedia.title == "Heat 2"))
        heat2.reasoning = "Same franchise as Other Film"
        heat2.payload_json = json.dumps(
            {
                "title_key": "movie:2",
                "recipe": {"reasons": ["Same franchise as Other Film"], "group_contributions": {"content": 1.0}},
            }
        )
        crime = session.scalar(select(SuggestedMedia).where(SuggestedMedia.title == "Crime Show"))
        crime.reasoning = "Because you watched Heat"
        crime.payload_json = json.dumps(
            {
                "title_key": "tv:10",
                "recipe": {"reasons": ["Because you watched Heat"], "group_contributions": {"related": 1.0}},
            }
        )
        session.commit()

    def wrong_lead(messages):
        payload = json.loads(messages[1]["content"])
        return json.dumps(
            {
                "reasons": [
                    {
                        "id": shown["id"],
                        "reason": "Because you watched Heat: same crime themes.",
                        "based_on_titles": ["Heat"],
                    }
                    for shown in payload["shown"]
                ]
            }
        )

    harness.llm.answer_fn = wrong_lead
    result = harness.run()
    prompt = _prompt(harness.llm.calls[0])
    shown = {item["title"]: item for item in prompt["shown"]}
    assert shown["Heat 2"]["builtin_watched_title"] == "Other Film"
    assert shown["Heat 2"]["driving_watched_titles"][0] == "Other Film"
    assert shown["Crime Show"]["builtin_watched_title"] == "Heat"
    assert "builtin_watched_title" in harness.llm.calls[0]["messages"][0]["content"]
    assert result["detail"]["rejections"].get("wrong_builtin_watched_title") == 1
    rows = {row.title: row for row in harness.suggested()}
    assert rows["Heat 2"].reasoning == "Same franchise as Other Film"
    assert rows["Crime Show"].reasoning == "Because you watched Heat: same crime themes."

    def right_leads(messages):
        payload = json.loads(messages[1]["content"])
        out = []
        for entry in payload["shown"]:
            lead = entry["builtin_watched_title"]
            out.append(
                {
                    "id": entry["id"],
                    "reason": f"Because you watched {lead}: same crime themes.",
                    "based_on_titles": [lead],
                }
            )
        return json.dumps({"reasons": out})

    harness.clear_reason_cache()
    harness.llm.answer_fn = right_leads
    result = harness.run()
    rows = {row.title: row for row in harness.suggested()}
    assert rows["Heat 2"].reasoning == "Because you watched Other Film: same crime themes."
    assert rows["Crime Show"].reasoning == "Because you watched Heat: same crime themes."
    assert result["detail"]["decorated"] == 2


def test_model_keeps_builtin_watched_title_spread_cap_of_three(tmp_path) -> None:
    harness = Harness(tmp_path)
    harness.add_session(
        key="other-film-watch",
        item_id="other-film-item",
        title="Other Film",
        started_at=datetime(2025, 11, 1, 20, 0, 0),
    )
    with harness.session_factory() as session:
        session.execute(delete(SuggestedMedia))
        session.execute(delete(StremioCatalogItem))
        for pos in range(4):
            builtin = "Heat" if pos < 3 else "Other Film"
            session.add(
                SuggestedMedia(
                    jellyfin_user_id="alex-id",
                    username="alex",
                    rank=pos + 1,
                    media_type="movie",
                    title=f"Cap Film {pos}",
                    overview="A crime film.",
                    production_year=2025,
                    score=2.0 - pos * 0.1,
                    reasoning=f"Same franchise as {builtin}",
                    payload_json=json.dumps(
                        {
                            "title_key": f"movie:{300 + pos}",
                            "recipe": {
                                "reasons": [f"Same franchise as {builtin}"],
                                "group_contributions": {"content": 1.0},
                            },
                        }
                    ),
                )
            )
        session.commit()

    def follows_builtin(messages):
        payload = json.loads(messages[1]["content"])
        return json.dumps(
            {
                "reasons": [
                    {
                        "id": shown["id"],
                        "reason": f"Because you watched {shown['builtin_watched_title']}: same themes.",
                        "based_on_titles": [shown["builtin_watched_title"]],
                    }
                    for shown in payload["shown"]
                ]
            }
        )

    harness.llm.answer_fn = follows_builtin
    result = harness.run()
    assert result["detail"]["decorated"] == 4
    rows = harness.suggested()
    counts: dict[str, int] = {}
    for row in rows:
        names = [name for name in ("Heat", "Other Film") if name.casefold() in row.reasoning.casefold()]
        assert names
        chosen = max(names, key=len)
        assert row.reasoning.startswith(f"Because you watched {chosen}:")
        counts[chosen] = counts.get(chosen, 0) + 1
    assert counts == {"Heat": 3, "Other Film": 1}


def test_one_word_library_titles_only_match_quoted_or_capitalized_mid_sentence() -> None:
    validate = v037_reasons.validate_reason
    detail_validate = v037_reasons._validate_reason_detail
    library = ["If", "Up", "Home", "Family", "Secret Library Film"]
    base = {"history_titles": ["Heat"], "library_titles": library, "shown_title": "Heat 2"}

    # Ordinary lowercase words that happen to be one-word titles are allowed.
    assert validate(
        {"reason": "Because you watched Heat: it is about home and family.", "based_on_titles": ["Heat"]},
        **base,
    ) is not None

    # Quoted one-word titles are still checked as titles.
    quoted = detail_validate(
        {"reason": 'Because you watched Heat: it is "Up".', "based_on_titles": ["Heat"]},
        **base,
    )
    assert quoted[0] is None and quoted[1] == "quoted_title_not_watched" and quoted[2] == "Up"

    quoted_lower = detail_validate(
        {"reason": "Because you watched Heat: it is 'up'.", "based_on_titles": ["Heat"]},
        **base,
    )
    assert quoted_lower[0] is None and quoted_lower[1] == "library_title_not_offered"
    assert quoted_lower[2] == "Up"

    # A one-word title capitalized in the middle of a sentence is rejected and named in the detail.
    mid = detail_validate(
        {"reason": "Because you watched Heat: Home is the heart.", "based_on_titles": ["Heat"]},
        **base,
    )
    assert mid[0] is None and mid[1] == "library_title_not_offered" and mid[2] == "Home"

    # Capitalized at a sentence start is ordinary capitalization, not a title mention.
    assert validate(
        {"reason": "Because you watched Heat: it is fun. Home is far.", "based_on_titles": ["Heat"]},
        **base,
    ) is not None

    # Part of the shown title or a capitalized name in its overview is allowed.
    assert validate(
        {"reason": "Because you watched Heat: Home Alone is fun.", "based_on_titles": ["Heat"]},
        history_titles=["Heat"], library_titles=library, shown_title="Home Alone",
    ) is not None
    assert validate(
        {"reason": "Because you watched Heat: Home is the heart.", "based_on_titles": ["Heat"]},
        history_titles=["Heat"], library_titles=library, shown_title="Heat 2",
        shown_overview="A story about Home.",
    ) is not None

    # Two-or-more-word titles keep the strict case-insensitive check.
    multi = detail_validate(
        {"reason": "Because you watched Heat: it resembles secret library film.", "based_on_titles": ["Heat"]},
        **base,
    )
    assert multi[0] is None and multi[1] == "library_title_not_offered"
    assert multi[2] == "Secret Library Film"


def test_one_word_title_match_logs_matched_title(tmp_path, caplog) -> None:
    harness = Harness(tmp_path)
    harness.add_library("home-item", "Home")

    def names_home(messages):
        payload = json.loads(messages[1]["content"])
        return json.dumps(
            {
                "reasons": [
                    {
                        "id": shown["id"],
                        "reason": "Because you watched Heat: Home is the heart.",
                        "based_on_titles": ["Heat"],
                    }
                    for shown in payload["shown"]
                ]
            }
        )

    harness.llm.answer_fn = names_home
    result = harness.run()
    assert result["detail"]["rejections"].get("library_title_not_offered") == 2
    assert result["detail"]["matched_titles"] == {"Home": 2}
    assert "matched_titles" in caplog.text
    assert "Home" in caplog.text
    assert {row.reasoning for row in harness.suggested()} == {
        "matches themes from your viewing",
        "recommended from titles you watched",
    }


def test_rejected_line_is_remembered_for_seven_days_then_asked_again(tmp_path) -> None:
    harness = Harness(tmp_path)

    def bad_line(messages):
        payload = json.loads(messages[1]["content"])
        return json.dumps(
            {
                "reasons": [
                    {
                        "id": shown["id"],
                        "reason": "Because you watched Heat: rated 8.4 with 11,350 votes.",
                        "based_on_titles": ["Heat"],
                    }
                    for shown in payload["shown"]
                ]
            }
        )

    harness.llm.answer_fn = bad_line
    start = datetime(2026, 1, 10, 0, 0, 0)
    first = harness.run(now=start)
    assert first["detail"]["decorated"] == 0
    assert first["detail"]["rejected_cached"] == 0
    assert len(harness.llm.calls) == 1

    second = harness.run(now=start + timedelta(days=1))
    assert second["detail"]["decorated"] == 0
    assert second["detail"]["fallback"] == 2
    assert second["detail"]["rejected_cached"] == 2
    assert len(harness.llm.calls) == 1

    third = harness.run(now=start + timedelta(days=8))
    assert third["detail"]["decorated"] == 0
    assert third["detail"]["rejected_cached"] == 0
    assert len(harness.llm.calls) == 2

    fourth = harness.run(now=start + timedelta(days=8, hours=1))
    assert fourth["detail"]["rejected_cached"] == 2
    assert len(harness.llm.calls) == 2


def test_allowed_title_spans_removed_before_forbidden_library_check() -> None:
    validate = v037_reasons.validate_reason
    detail_validate = v037_reasons._validate_reason_detail
    library = [
        "Despicable Me", "Despicable Me 2",
        "The Addams Family", "The Addams Family 2",
        "Minions", "Minions & Monsters",
        "Garfield", "The Garfield Movie",
        "Ted", "Up",
    ]
    history = ["Despicable Me 2", "The Addams Family 2", "Minions & Monsters", "The Garfield Movie"]
    shown = "Heat 2"

    # A library title inside an allowed shown/offered title is removed before checking.
    for reason in (
        "Because you watched Despicable Me 2: Despicable Me 2 is fun.",
        "Because you watched The Addams Family 2: The Addams Family 2 is fun.",
        "Because you watched Minions & Monsters: Minions & Monsters is fun.",
        "Because you watched The Garfield Movie: The Garfield Movie is fun.",
    ):
        assert validate(
            {"reason": reason, "based_on_titles": [history[0]]},
            history_titles=history, library_titles=library, shown_title=shown,
        ) is not None

    # A forbidden title itself is still rejected after allowed spans are removed.
    bad = detail_validate(
        {"reason": "Because you watched Despicable Me 2: Despicable Me is fun.", "based_on_titles": ["Despicable Me 2"]},
        history_titles=history, library_titles=library, shown_title=shown,
    )
    assert bad[0] is None and bad[1] == "library_title_not_offered"
    assert bad[2] == "Despicable Me"

    # A title inside a word or a lower-case common word never counts.
    assert validate(
        {"reason": "Because you watched Despicable Me 2: it is a great film.", "based_on_titles": ["Despicable Me 2"]},
        history_titles=history, library_titles=library, shown_title=shown,
    ) is not None
    assert validate(
        {"reason": "Because you watched Despicable Me 2: it is upcoming and tediously long.", "based_on_titles": ["Despicable Me 2"]},
        history_titles=history, library_titles=library, shown_title=shown,
    ) is not None


def test_run_compiles_one_matcher_per_run_and_cached_run_skips_validation(tmp_path, monkeypatch) -> None:
    harness = Harness(tmp_path)
    original_matcher = v037_reasons._LibraryTitleMatcher
    constructions = {"count": 0}

    class CountingMatcher(original_matcher):
        def __init__(self, titles):
            constructions["count"] += 1
            super().__init__(titles)

    monkeypatch.setattr(v037_reasons, "_LibraryTitleMatcher", CountingMatcher)
    first = harness.run()
    assert first["detail"]["decorated"] == 2
    assert constructions["count"] == 1

    def fail_validation(*args, **kwargs):
        raise AssertionError("cached run must not validate unchanged inputs again")

    monkeypatch.setattr(v037_reasons, "_validate_reason_detail", fail_validation)
    second = harness.run()
    assert second["detail"]["decorated"] == 2
    assert second["detail"]["cached"] == 2
    assert len(harness.llm.calls) == 1
    assert all(row.reasoning == GOOD_REASON for row in harness.suggested())
