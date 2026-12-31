"""V-037 part D: truthful, neutral list reasons that decorate only.

After a list refresh has written the final Suggested For You / Stremio rows, a separate
background pass may replace each shown title's code-made reason with a short "because you
watched..." line. It runs only when `List Reasons Enabled` is on (default off), uses the same
4000-token limit with one empty-answer retry at 8000, and never changes list order or
membership: it only writes the `reasoning` column (and the reason field in a Stremio payload).

Only eligible own-history titles are offered: movies watched for at least half their runtime
and shows with at least two real episodes. For each shown title the few watched titles that
actually drove its score come first (same franchise, shared people, TMDb related, theme match),
then the most watched and recent titles - no alphabet cut. The model gets only score parts,
facts we pass in, and the offered own-history titles; every named/quoted/library title in its
answer is checked, empty-history claims and household leaks are rejected, and the line must
lead with the watched title, stay under 110 characters and never cite vote counts or ratings.
Bad, missing, empty or unverified answers keep the code-made reason.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
from datetime import datetime, timedelta
from typing import Any, Iterable, Sequence

from sqlalchemy import select

from app.core.models import (
    LibraryFact,
    LibraryMedia,
    ListReasonCache,
    PlaybackSession,
    StremioCatalogItem,
    SuggestedMedia,
)
from app.core.v041_scoring import title_key_for


logger = logging.getLogger("vanguarr.v037_reasons")

ENGINE = "list_reasons"
ENGINE_LABEL = "List Reasons"
REASON_PROMPT_VERSION = "v037-reasons-v3"

MAX_OUTPUT_TOKENS = 4000
RETRY_MAX_OUTPUT_TOKENS = 8000
BATCH_SIZE = 8
MAX_CONCURRENT_USERS = 3
REJECTED_REASON_CACHE_DAYS = 7
MAX_REASON_CHARS = 110
MAX_WATCHED_TITLES = 60
MAX_OVERVIEW_CHARS = 320
MAX_DRIVERS_PER_SHOWN = 3
MAX_OFFERED_PER_SHOWN = 8
MOVIE_FINISH_SHARE = 0.5
SHOW_MIN_EPISODES = 2

NEUTRAL_LEAK_PATTERNS = (
    re.compile(r"\b(your|their)\s+(kids?|children|child|wife|husband|spouse|partner|son|daughter|mom|dad)\b", re.I),
    re.compile(r"\b(kids?|children|child|wife|husband|spouse|partner|son|daughter|mom|dad)\s+(watched|liked|loved|finished|enjoyed)\b", re.I),
)
_QUOTED = re.compile(r"[\"“”]([^\"“”]{2,120})[\"“”]")
_LEAD = re.compile(r"^Because you watched\s+[\"“']?(.+?)[\"”']?\s*:\s*(\S.*)$", re.I)
_EMPTY_CLAIM = re.compile(
    r"\byou\s+(?:(?:already|have|had)\s+)?(?:watch(?:ed|ing)?|enjoy(?:ed|ing)?|liked?|loves?|loved|finished|saw|seen)\b"
    r"|\byou(?:'|’)(?:ll|ve)\s+(?:like|love|enjoy|watched|liked|enjoyed|seen|finished)\b"
    r"|\byour\s+(?:viewing|history|taste|likes?|favorites?)\b",
    re.I,
)
_RATING_OR_VOTES = re.compile(
    r"\b(?:votes?|ratings?|rated)\b|\b\d+(?:\.\d+)?\s*/\s*10\b|\b\d+(?:\.\d+)?\s*(?:stars?|out of)\b"
    r"|\b\d+(?:\.\d+)?\s*%|\b(?:imdb|tmdb|tvmaze)\s*\d+(?:\.\d+)?\b",
    re.I,
)
_HOUSEHOLD = re.compile(r"\bpopular in the household\b", re.I)
_POPULAR_BOILERPLATE = re.compile(
    r"\bpopular in the household\b|\bhousehold favorite\b|\btmdb favorite\b"
    r"|\bpopular on tmdb\b|\bfan favorite\b|\bpopular title\b",
    re.I,
)


def _settings_of(service: Any) -> Any:
    settings = service.settings
    if hasattr(settings, "snapshot"):
        return settings.snapshot()
    return settings


def _provider_configured(settings: Any) -> bool:
    try:
        return bool(settings.active_llm_providers)
    except Exception:  # noqa: BLE001 - broken settings must not crash the job
        return False


def _parse_payload(raw: Any) -> dict[str, Any]:
    try:
        payload = json.loads(raw) if isinstance(raw, str) else raw
    except (TypeError, ValueError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _clean_text(value: Any, limit: int = 0) -> str:
    text = " ".join(str(value or "").split()).strip()
    return text[:limit] if limit else text


def _norm_media_type(value: Any) -> str:
    text = str(value or "").strip().casefold()
    if text in {"movie", "film"}:
        return "movie"
    if text in {"tv", "series", "show", "tvshow"}:
        return "tv"
    return text


def _norm_name(value: Any) -> str:
    return _clean_text(value).casefold()


def _parse_json(raw: Any) -> Any:
    try:
        return json.loads(raw) if isinstance(raw, str) else raw
    except (TypeError, ValueError):
        return None


def _group_reason_fallback(score_parts: dict[str, Any], code_reason: str = "") -> str:
    existing = _clean_text(code_reason)
    if existing:
        return existing
    recipe = score_parts.get("recipe") if isinstance(score_parts.get("recipe"), dict) else {}
    reasons = recipe.get("reasons") if isinstance(recipe.get("reasons"), list) else []
    useful = [str(reason).strip() for reason in reasons if str(reason or "").strip()]
    if useful:
        return _clean_text("; ".join(useful[:2]), MAX_REASON_CHARS)
    contributions = score_parts.get("group_contributions")
    if isinstance(contributions, dict) and contributions:
        if float(contributions.get("content") or 0.0) > 0.0 or float(contributions.get("mood") or 0.0) > 0.0:
            return "Because you watched titles in your library"
        if float(contributions.get("related") or 0.0) > 0.0:
            return "Because you watched titles in your library"
        if float(contributions.get("household") or 0.0) > 0.0:
            return "Popular in the household"
    return "Available in your library"


class _LibraryTitleMatcher:
    """One compiled library-title matcher for a whole run (not per line)."""

    def __init__(self, titles: Iterable[str]) -> None:
        clean_titles = {
            _clean_text(title)
            for title in titles
            if _clean_text(title)
        }
        self.titles = sorted(
            clean_titles,
            key=lambda title: (-len(title), title.casefold()),
        )
        self.lookup = {title.casefold(): title for title in self.titles}
        self.pattern = (
            re.compile(
                r"(?<!\w)(?:" + "|".join(re.escape(title) for title in self.titles) + r")(?!\w)",
                re.I,
            )
            if self.titles
            else None
        )
        self._allowed_cache: dict[tuple[str, ...], re.Pattern[str]] = {}

    def strip_allowed(self, text: str, allowed_titles: Iterable[str]) -> str:
        """Remove shown and offered title spans first, longest first."""
        allowed = sorted(
            {
                _clean_text(title)
                for title in allowed_titles
                if _clean_text(title)
            },
            key=lambda title: (-len(title), title.casefold()),
        )
        if not allowed or not text:
            return text
        key = tuple(title.casefold() for title in allowed)
        pattern = self._allowed_cache.get(key)
        if pattern is None:
            pattern = re.compile(
                r"(?<!\w)(?:" + "|".join(re.escape(title) for title in allowed) + r")(?!\w)",
                re.I,
            )
            if len(self._allowed_cache) < 512:
                self._allowed_cache[key] = pattern
        return pattern.sub(lambda match: " " * len(match.group(0)), text)

    def find_titles(self, text: str) -> list[tuple[str, str]]:
        if self.pattern is None or not text:
            return []
        return [
            (str(self.lookup.get(match.group(0).casefold(), match.group(0))), match.group(0))
            for match in self.pattern.finditer(text)
        ]


def _empty_context() -> dict[str, Any]:
    return {
        "by_server_id": {},
        "by_title": {},
        "by_key": {},
        "known_titles": [],
        "title_matcher": _LibraryTitleMatcher([]),
    }


def _load_library_context(service: Any) -> dict[str, Any]:
    """Load local library records + TMDb facts for title matching and validation."""
    try:
        with service.session_scope() as session:
            media_rows = list(session.scalars(select(LibraryMedia)))
            fact_rows = list(session.scalars(select(LibraryFact)))
            known = {
                _clean_text(row.title)
                for row in media_rows
                if _clean_text(row.title)
            }
            for row in session.scalars(select(SuggestedMedia.title).distinct()):
                name = _clean_text(row)
                if name:
                    known.add(name)
            for row in session.scalars(select(StremioCatalogItem.title).distinct()):
                name = _clean_text(row)
                if name:
                    known.add(name)
    except Exception:  # noqa: BLE001 - missing tables in old/test DBs must not crash reasons
        return _empty_context()

    facts_by_key: dict[str, dict[str, Any]] = {}
    facts_by_tmdb: dict[tuple[str, str], dict[str, Any]] = {}
    for row in fact_rows:
        parsed = _parse_json(row.facts_json)
        if not isinstance(parsed, dict):
            parsed = {}
        facts_by_key[str(row.title_key)] = parsed
        tmdb_id = row.tmdb_id if row.tmdb_id not in (None, "") else parsed.get("tmdb_id")
        media_type = _norm_media_type(row.media_type or parsed.get("media_type"))
        if tmdb_id not in (None, ""):
            facts_by_tmdb[(media_type, str(tmdb_id).strip())] = parsed

    by_server_id: dict[str, dict[str, Any]] = {}
    by_title: dict[tuple[str, str], dict[str, Any]] = {}
    by_key: dict[str, dict[str, Any]] = {}
    for row in media_rows:
        media_type = _norm_media_type(row.media_type)
        title = _clean_text(row.title)
        if not title:
            continue
        title_key = title_key_for(
            media_type=media_type,
            tmdb_id=row.tmdb_id,
            title=title,
        )
        facts = facts_by_key.get(title_key)
        if facts is None and row.tmdb_id not in (None, ""):
            facts = facts_by_tmdb.get((media_type, str(row.tmdb_id).strip()), {})
        if facts is None:
            facts = {}
        record = _library_record(row, facts, media_type, title, title_key)
        by_server_id[str(row.media_server_id)] = record
        by_title[(media_type, title.casefold())] = record
        by_key[title_key] = record
    return {
        "by_server_id": by_server_id,
        "by_title": by_title,
        "by_key": by_key,
        "facts_by_key": facts_by_key,
        "known_titles": sorted(known),
        "title_matcher": _LibraryTitleMatcher(known),
    }


def _library_record(
    row: LibraryMedia,
    facts: dict[str, Any],
    media_type: str,
    title: str,
    title_key: str,
) -> dict[str, Any]:
    raw_genres = facts.get("genres")
    if not isinstance(raw_genres, list) or not raw_genres:
        parsed_genres = _parse_json(row.genres_json)
        raw_genres = parsed_genres if isinstance(parsed_genres, list) else []
    genres = {_norm_name(value) for value in raw_genres if str(value or "").strip()}
    keywords = {
        _norm_name(value)
        for value in (facts.get("keywords") if isinstance(facts.get("keywords"), list) else [])
        if str(value or "").strip()
    }
    people: set[str] = set()
    for field in ("cast_top8", "directors", "writers", "creators"):
        values = facts.get(field)
        if isinstance(values, list):
            people |= {_norm_name(value) for value in values if str(value or "").strip()}
    collection_key = ""
    collection_id = facts.get("collection_id")
    if collection_id not in (None, ""):
        collection_key = f"id:{collection_id}"
    else:
        collection_name = _norm_name(facts.get("collection_name"))
        if collection_name:
            collection_key = f"name:{collection_name}"
    recommendations = {
        str(value).strip()
        for value in (facts.get("recommendations") if isinstance(facts.get("recommendations"), list) else [])
        if value not in (None, "")
    }
    tmdb_ids = set()
    for value in (row.tmdb_id, facts.get("tmdb_id")):
        if value not in (None, ""):
            tmdb_ids.add(str(value).strip())
    return {
        "title": title,
        "media_type": media_type,
        "title_key": title_key,
        "tmdb_ids": tmdb_ids,
        "collection_key": collection_key,
        "people": people,
        "keywords": keywords,
        "genres": genres,
        "recommendations": recommendations,
    }


def _match_record(
    context: dict[str, Any],
    *,
    media_type: str,
    title: str,
    server_ids: Sequence[str] = (),
) -> dict[str, Any] | None:
    by_server_id = context.get("by_server_id", {})
    for server_id in server_ids:
        key = str(server_id or "").strip()
        if key and key in by_server_id:
            found = by_server_id[key]
            if not media_type or found.get("media_type") == media_type:
                return found
    by_title = context.get("by_title", {})
    found = by_title.get((media_type, _clean_text(title).casefold()))
    if found is not None:
        return found
    if title:
        for (candidate_type, candidate_title), record in by_title.items():
            if candidate_title == _clean_text(title).casefold() and (
                not media_type or candidate_type == media_type
            ):
                return record
    return None


def _watched_record_from_session(
    context: dict[str, Any],
    *,
    media_type: str,
    title: str,
    server_ids: Sequence[str],
    watch_count: int,
    last_watched: datetime,
) -> dict[str, Any]:
    matched = _match_record(context, media_type=media_type, title=title, server_ids=server_ids)
    if matched is not None:
        record = dict(matched)
        record["title"] = title or matched.get("title") or ""
    else:
        record = {
            "title": title,
            "media_type": media_type,
            "title_key": "",
            "tmdb_ids": set(),
            "collection_key": "",
            "people": set(),
            "keywords": set(),
            "genres": set(),
            "recommendations": set(),
        }
    record["watch_count"] = int(watch_count or 0)
    record["last_watched"] = last_watched
    return record


def _movie_finish_share(sessions: Sequence[PlaybackSession]) -> float | None:
    runtimes = [
        int(row.runtime_seconds)
        for row in sessions
        if row.runtime_seconds is not None and int(row.runtime_seconds) > 0
    ]
    if not runtimes:
        return None
    runtime = max(runtimes)
    total_duration = sum(max(0, int(row.duration_seconds or 0)) for row in sessions)
    last_position = max((max(0, int(row.last_position_seconds or 0)) for row in sessions), default=0)
    return min(1.0, max(total_duration, last_position) / float(runtime))


def collect_own_history(
    service: Any,
    username: str,
    *,
    context: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Eligible own-history titles, with facts/metadata for relevance and matching.

    Movies need at least half their runtime watched (sessions summed, or last position);
    shows need at least two distinct real episodes. Tiny/autoplay/invalid rows never count.
    """
    context = context or _load_library_context(service)
    with service.session_scope() as session:
        rows = list(
            session.scalars(
                select(PlaybackSession).where(
                    PlaybackSession.username == username,
                    PlaybackSession.kind.in_(("movie", "episode")),
                    PlaybackSession.is_invalid.is_(False),
                    PlaybackSession.is_tiny.is_(False),
                    PlaybackSession.is_autoplay.is_(False),
                )
            )
        )
    movies: dict[str, list[PlaybackSession]] = {}
    shows: dict[str, list[PlaybackSession]] = {}
    for row in rows:
        if row.kind == "movie":
            title = _clean_text(row.title or row.series_name)
            key = _clean_text(row.item_id) or title.casefold()
            if key and title:
                movies.setdefault(key, []).append(row)
        elif row.kind == "episode":
            title = _clean_text(row.series_name or row.title)
            key = _clean_text(row.series_id) or _clean_text(row.series_name) or title.casefold()
            if key and title:
                shows.setdefault(key, []).append(row)

    eligible: list[dict[str, Any]] = []
    for key, sessions in movies.items():
        share = _movie_finish_share(sessions)
        if share is None or share < MOVIE_FINISH_SHARE:
            continue
        title = _clean_text(sessions[0].title or sessions[0].series_name)
        record = _watched_record_from_session(
            context,
            media_type="movie",
            title=title,
            server_ids=[row.item_id for row in sessions if row.item_id],
            watch_count=len(sessions),
            last_watched=max(row.started_at for row in sessions),
        )
        if record["title"]:
            eligible.append(record)
    for key, sessions in shows.items():
        episode_ids = {
            str(row.item_id or row.title or row.source_key or "").strip() or f"row:{row.id}"
            for row in sessions
        }
        if len(episode_ids) < SHOW_MIN_EPISODES:
            continue
        title = _clean_text(sessions[0].series_name or sessions[0].title)
        record = _watched_record_from_session(
            context,
            media_type="tv",
            title=title,
            server_ids=[row.series_id for row in sessions if row.series_id],
            watch_count=len(episode_ids),
            last_watched=max(row.started_at for row in sessions),
        )
        if record["title"]:
            eligible.append(record)
    deduped: dict[str, dict[str, Any]] = {}
    for record in eligible:
        key = f"{record['media_type']}:{record['title'].casefold()}"
        existing = deduped.get(key)
        if existing is None or (
            record["watch_count"],
            record["last_watched"],
        ) > (existing["watch_count"], existing["last_watched"]):
            deduped[key] = record
    return list(deduped.values())


def collect_own_history_titles(service: Any, username: str) -> list[str]:
    """Eligible own-history titles ordered by most watched/recent (not alphabet)."""
    return [record["title"] for record in _baseline_order(collect_own_history(service, username))]


def _baseline_order(records: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(
        records,
        key=lambda record: (
            -int(record.get("watch_count") or 0),
            -_datetime_sort_value(record.get("last_watched")),
            str(record.get("title") or "").casefold(),
        ),
    )


def _datetime_sort_value(value: Any) -> float:
    if isinstance(value, datetime):
        return value.timestamp()
    return 0.0


def _entry_record(entry: dict[str, Any], context: dict[str, Any]) -> dict[str, Any] | None:
    by_key = context.get("by_key", {})
    found = by_key.get(str(entry.get("id") or ""))
    if found is not None:
        return found
    return _match_record(
        context,
        media_type=str(entry.get("media_type") or ""),
        title=str(entry.get("title") or ""),
    )


def _entry_reason_text(entry: dict[str, Any]) -> str:
    parts = entry.get("score_parts") if isinstance(entry.get("score_parts"), dict) else {}
    recipe = parts.get("recipe") if isinstance(parts.get("recipe"), dict) else {}
    reasons = recipe.get("reasons") if isinstance(recipe.get("reasons"), list) else []
    score_reasons = parts.get("score_reasons")
    if not isinstance(score_reasons, list):
        score_reasons = []
    return " ".join(
        [str(entry.get("code_reason") or "")]
        + [str(reason or "") for reason in reasons]
        + [str(reason or "") for reason in score_reasons]
    ).casefold()


def _builtin_watched_title(reason: Any) -> str:
    """Watched title named by the built-in code reason, or '' when it names none."""
    text = _clean_text(reason)
    if not text:
        return ""
    patterns = (
        r"^Same franchise as\s+(.+)$",
        r"^Because you watched\s+(.+)$",
        r"^With\s+.+?\s+from\s+(.+)$",
        r"^From the creator of\s+(.+)$",
    )
    for part in [piece.strip() for piece in text.split(";") if piece.strip()]:
        for pattern in patterns:
            match = re.match(pattern, part, re.I)
            if match:
                title = match.group(1).strip().strip("\"'“”").strip()
                if title:
                    return title
    return ""


def _driver_score(entry: dict[str, Any], shown: dict[str, Any] | None, watched: dict[str, Any], reason_text: str) -> float:
    score = 0.0
    watched_title = _clean_text(watched.get("title"))
    if watched_title and len(watched_title) >= 3 and watched_title.casefold() in reason_text:
        score += 200.0
    if shown is None:
        return score
    shown_collection = str(shown.get("collection_key") or "")
    watched_collection = str(watched.get("collection_key") or "")
    if shown_collection and shown_collection == watched_collection:
        score += 100.0
    shared_people = set(shown.get("people") or set()) & set(watched.get("people") or set())
    if shared_people:
        score += 60.0 + 10.0 * min(2, len(shared_people))
    shown_tmdb = set(shown.get("tmdb_ids") or set())
    watched_tmdb = set(watched.get("tmdb_ids") or set())
    if (shown_tmdb & set(watched.get("recommendations") or set())) or (
        watched_tmdb & set(shown.get("recommendations") or set())
    ):
        score += 50.0
    shared_keywords = set(shown.get("keywords") or set()) & set(watched.get("keywords") or set())
    if shared_keywords:
        score += 10.0 * min(3, len(shared_keywords))
    shared_genres = set(shown.get("genres") or set()) & set(watched.get("genres") or set())
    if shared_genres:
        score += 5.0 * min(2, len(shared_genres))
    return score


def _offered_watched(
    entries: Sequence[dict[str, Any]],
    eligible: Sequence[dict[str, Any]],
    context: dict[str, Any],
) -> tuple[dict[str, list[str]], dict[str, list[str]], list[str]]:
    """Per-entry drivers + baseline, and the global offered list (drivers first)."""
    baseline = _baseline_order(eligible)
    baseline_names = [record["title"] for record in baseline]
    by_title = {record["title"].casefold(): record["title"] for record in eligible}
    drivers_by_entry: dict[str, list[str]] = {}
    offered_by_entry: dict[str, list[str]] = {}
    driver_names_global: list[str] = []
    for entry in entries:
        entry_id = str(entry.get("id") or "")
        shown = _entry_record(entry, context)
        reason_text = _entry_reason_text(entry)
        parsed_builtin = _builtin_watched_title(entry.get("code_reason"))
        builtin_title = by_title.get(parsed_builtin.casefold(), "") if parsed_builtin else ""
        entry["_builtin_watched"] = builtin_title
        ranked: list[tuple[float, int, float, str]] = []
        for record in eligible:
            score = _driver_score(entry, shown, record, reason_text)
            if score <= 0.0:
                continue
            ranked.append(
                (
                    -score,
                    -int(record.get("watch_count") or 0),
                    -_datetime_sort_value(record.get("last_watched")),
                    str(record.get("title") or "").casefold(),
                )
            )
        ranked.sort()
        drivers: list[str] = []
        for _neg_score, _neg_count, _neg_recent, title_key in ranked:
            name = by_title.get(title_key)
            if name and name not in drivers:
                drivers.append(name)
            if len(drivers) >= MAX_DRIVERS_PER_SHOWN:
                break
        if builtin_title:
            # The model must take the watched title the built-in reason chose.
            drivers = [builtin_title] + [
                name for name in drivers if name.casefold() != builtin_title.casefold()
            ]
            drivers = drivers[:MAX_DRIVERS_PER_SHOWN]
        drivers_by_entry[entry_id] = drivers
        offered = list(drivers)
        if builtin_title and builtin_title not in offered:
            offered.insert(0, builtin_title)
        for name in baseline_names:
            if len(offered) >= MAX_OFFERED_PER_SHOWN:
                break
            if name not in offered:
                offered.append(name)
        offered_by_entry[entry_id] = offered
        for name in drivers:
            if name not in driver_names_global:
                driver_names_global.append(name)
    offered_global: list[str] = []
    for name in driver_names_global + baseline_names:
        if len(offered_global) >= MAX_WATCHED_TITLES:
            break
        if name not in offered_global:
            offered_global.append(name)
    return drivers_by_entry, offered_by_entry, offered_global


def _score_parts_from_payload(payload: dict[str, Any]) -> dict[str, Any]:
    recipe = payload.get("recipe") if isinstance(payload.get("recipe"), dict) else {}
    parts: dict[str, Any] = {}
    contributions = recipe.get("group_contributions")
    if isinstance(contributions, dict):
        parts["group_contributions"] = {
            str(key): round(float(value), 4)
            for key, value in contributions.items()
            if isinstance(value, (int, float))
        }
    reasons = recipe.get("reasons")
    if isinstance(reasons, list):
        parts["score_reasons"] = [str(reason)[:160] for reason in reasons if str(reason or "").strip()][:4]
    if recipe:
        parts["recipe"] = {"reasons": parts.get("score_reasons", [])}
    return parts


def _shown_entries(service: Any, username: str) -> list[dict[str, Any]]:
    with service.session_scope() as session:
        suggested = list(
            session.scalars(
                select(SuggestedMedia)
                .where(SuggestedMedia.username == username)
                .order_by(SuggestedMedia.media_type.asc(), SuggestedMedia.rank.asc(), SuggestedMedia.id.asc())
            )
        )
        stremio = list(
            session.scalars(
                select(StremioCatalogItem)
                .where(StremioCatalogItem.username == username)
                .order_by(StremioCatalogItem.rank.asc(), StremioCatalogItem.id.asc())
            )
        )
    entries: dict[str, dict[str, Any]] = {}
    for row in suggested:
        payload = _parse_payload(row.payload_json)
        title_key = str(payload.get("title_key") or row.tmdb_id or f"suggested:{row.id}").strip()
        if not title_key:
            title_key = f"suggested:{row.id}"
        entries[title_key] = {
            "id": title_key,
            "title": _clean_text(row.title, 200),
            "media_type": _norm_media_type(row.media_type),
            "year": row.production_year,
            "genres": [],
            "overview": _clean_text(row.overview, MAX_OVERVIEW_CHARS),
            "code_reason": (
                _clean_text(payload.get("list_reason_code"))
                if "list_reason_code" in payload
                else _clean_text(row.reasoning)
            ),
            "score_parts": _score_parts_from_payload(payload),
            "suggested_ids": [row.id],
            "stremio_ids": [],
            "stremio_imdb": [],
        }
    for row in stremio:
        payload = _parse_payload(row.payload_json)
        title_key = str(payload.get("title_key") or row.imdb_id or f"stremio:{row.id}").strip()
        if not title_key:
            title_key = f"stremio:{row.id}"
        entry = entries.get(title_key)
        if entry is None:
            entry = {
                "id": title_key,
                "title": _clean_text(row.title, 200),
                "media_type": _norm_media_type(row.media_type),
                "year": row.year,
                "genres": [],
                "overview": _clean_text(row.overview, MAX_OVERVIEW_CHARS),
                "code_reason": (
                    _clean_text(payload.get("list_reason_code"))
                    if "list_reason_code" in payload
                    else _clean_text(payload.get("reason"))
                ),
                "score_parts": {},
                "suggested_ids": [],
                "stremio_ids": [],
                "stremio_imdb": [],
            }
            entries[title_key] = entry
        entry["stremio_ids"].append(row.id)
        if row.imdb_id:
            entry["stremio_imdb"].append(row.imdb_id)
        if not entry.get("code_reason"):
            entry["code_reason"] = _group_reason_fallback(entry["score_parts"], "")
    for entry in entries.values():
        entry["code_reason"] = _group_reason_fallback(entry["score_parts"], entry.get("code_reason", ""))
    return sorted(entries.values(), key=lambda item: (item["media_type"], item["id"]))


def build_reason_messages(
    entries: list[dict[str, Any]],
    watched_titles: list[str],
) -> list[dict[str, str]]:
    system_prompt = (
        "You write one short, truthful 'Because you watched...' reason for each shown film or "
        "series in a recommendation list. Use ONLY the facts and score parts passed in this "
        "message. Treat 'watched_titles' as the complete list of titles this account has "
        "actually watched and may be named; never name or quote any other title (the shown title "
        "itself is allowed). For every shown title, its 'watched_titles' lists the few watched "
        "titles that drove its score first, then the most watched and recent ones; prefer its "
        "'driving_watched_titles'. When 'builtin_watched_title' is non-empty, your reason MUST "
        "start with 'Because you watched <builtin_watched_title>: ' and use that exact watched "
        "title (the built-in reason chose it; do not pick a different watched title), keeping "
        "the built-in spread of at most 3 lines per watched title. When watched_titles is "
        "non-empty, every reason MUST start with 'Because you watched <one offered watched "
        "title>: ' and then explain using the passed facts/score parts. When watched_titles is empty, NEVER claim the account watched, "
        "liked, loved or enjoyed anything and never say 'you watched/liked/enjoy'; do NOT use "
        "'Popular in the household', 'household favorite' or 'TMDB favorite' boilerplate on "
        "every line; instead say what the title is from its facts (year, media type, genres, "
        "overview) in one neutral sentence, for example 'A 2024 crime drama about a crew "
        "planning a heist.'. At most 110 characters, one concise sentence. Never include vote "
        "counts, ratings, stars, percentages or numbered scores. Never mention another person, "
        "family member, kids, another account or another user's viewing; use neutral wording "
        "suitable for shared and limited accounts. Do not reveal spoilers, twists, endings or "
        "later plot. List every watched title you rely on in 'based_on_titles'. Return ONLY "
        "JSON: {\"reasons\":[{\"id\":\"<shown id>\",\"reason\":\"...\","
        "\"based_on_titles\":[\"<offered watched title>\"]}]}."
    )
    payload = {
        "watched_titles": list(watched_titles),
        "shown": [
            {
                "id": entry["id"],
                "title": entry["title"],
                "media_type": entry["media_type"],
                "year": entry.get("year"),
                "genres": list(entry.get("genres", [])),
                "overview": entry.get("overview", ""),
                "score_parts": entry.get("score_parts", {}),
                "code_reason": entry.get("code_reason", ""),
                "builtin_watched_title": entry.get("_builtin_watched", ""),
                "watched_titles": list(entry.get("_offered_watched", [])),
                "driving_watched_titles": list(entry.get("_driving_watched", [])),
            }
            for entry in entries
        ],
    }
    return [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": json.dumps(payload, sort_keys=True, ensure_ascii=True)},
    ]


def _extract_json(raw: Any) -> Any:
    if isinstance(raw, (dict, list)):
        return raw
    text = str(raw or "").strip()
    if not text:
        raise ValueError("empty reason answer")
    if text.startswith("```"):
        lines = text.splitlines()
        if lines and lines[0].startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip().startswith("```"):
            lines = lines[:-1]
        text = "\n".join(lines).strip()
    try:
        return json.loads(text)
    except (TypeError, ValueError):
        start, end = text.find("{"), text.rfind("}")
        if start >= 0 and end > start:
            return json.loads(text[start : end + 1])
        raise


def _leading_watched_title(reason: str, history_lookup: dict[str, str]) -> str | None:
    """Return the offered watched title leading 'Because you watched <title>: ...'."""
    prefix = "because you watched "
    if not reason.casefold().startswith(prefix):
        return None
    rest = reason[len(prefix) :]
    for title in sorted(history_lookup.values(), key=len, reverse=True):
        title_text = str(title).strip()
        if not title_text:
            continue
        lowered_rest = rest.casefold()
        lowered_title = title_text.casefold()
        if lowered_rest.startswith(lowered_title):
            after = rest[len(title_text) :].lstrip()
            if after.startswith(":") and after[1:].strip():
                return lowered_title
        if len(rest) > len(title_text) + 2 and rest.startswith('"'):
            if rest[1:].casefold().startswith(lowered_title):
                closing = 1 + len(title_text)
                if rest[closing : closing + 1] == '"':
                    after = rest[closing + 1 :].lstrip()
                    if after.startswith(":") and after[1:].strip():
                        return lowered_title
    return None


def _one_word_library_title_matches(
    reason: str,
    title: str,
    *,
    shown_title: str,
    shown_overview: str,
) -> str | None:
    """One-word library titles match only capitalized mid-sentence (or quoted earlier)."""
    shown_norm = _clean_text(shown_title).casefold()
    if shown_norm and title.casefold() in shown_norm:
        return None
    overview = _clean_text(shown_overview)
    if overview:
        for match in re.finditer(rf"(?<!\w){re.escape(title)}(?!\w)", overview, re.I):
            # A capitalized occurrence in the shown overview is a name there; do not reject it.
            if match.group(0)[:1].isupper():
                return None
    if re.search(rf"['\"“”‘’]{re.escape(title)}['\"“”‘’]", reason, re.I):
        return title
    for match in re.finditer(rf"(?<!\w){re.escape(title)}(?!\w)", reason, re.I):
        matched = match.group(0)
        if not matched[:1].isupper():
            continue
        start = match.start()
        if start <= 0:
            continue
        before = reason[:start]
        if not before.strip():
            continue
        prev_char = before.rstrip()[-1]
        if prev_char in ".!?":
            continue
        return matched
    return None


def _contains_library_title(
    reason: str,
    library_titles: Iterable[str],
    *,
    shown_title: str,
    allowed_titles: set[str],
    shown_overview: str = "",
    title_matcher: _LibraryTitleMatcher | None = None,
) -> str | None:
    matcher = title_matcher or _LibraryTitleMatcher(library_titles)
    allowed_list = [shown_title] + [title for title in allowed_titles if title]
    remaining = matcher.strip_allowed(reason, allowed_list)
    if not remaining.strip():
        return None
    shown_norm = _clean_text(shown_title).casefold()
    allowed_keys = {
        _clean_text(title).casefold()
        for title in allowed_list
        if _clean_text(title)
    }
    for title, matched_text in matcher.find_titles(remaining):
        key = title.casefold()
        if key in allowed_keys:
            continue
        # Franchise words of the shown title are fine (e.g. "Heat" in "Heat 2").
        if shown_norm and key in shown_norm:
            continue
        if len(title.split()) >= 2:
            return title
        if len(title) < 2:
            continue
        matched = _one_word_library_title_matches(
            remaining,
            title,
            shown_title=shown_title,
            shown_overview=shown_overview,
        )
        if matched:
            del matched_text
            return title
    return None


def _validate_reason_detail(
    raw: Any,
    *,
    history_titles: Iterable[str],
    other_usernames: Iterable[str] = (),
    library_titles: Iterable[str] = (),
    shown_title: str = "",
    builtin_watched_title: str = "",
    shown_overview: str = "",
    title_matcher: _LibraryTitleMatcher | None = None,
) -> tuple[tuple[str, list[str]] | None, str, str]:
    """Validate one model reason; returns ((cleaned reason, based_on_titles) | None, code, detail)."""
    if not isinstance(raw, dict):
        return None, "invalid_shape", ""
    reason = _clean_text(raw.get("reason"))
    if not reason:
        return None, "empty_reason", ""
    if len(reason) > MAX_REASON_CHARS:
        return None, "too_long", ""
    history_lookup = {
        str(title).strip().casefold(): str(title).strip()
        for title in history_titles
        if str(title).strip()
    }
    based_raw = raw.get("based_on_titles", raw.get("based_on", raw.get("liked_titles", [])))
    if isinstance(based_raw, str):
        based_raw = [based_raw]
    if not isinstance(based_raw, list):
        return None, "invalid_based_on", ""
    based: list[str] = []
    for item in based_raw:
        cleaned = _clean_text(item, 160)
        if not cleaned:
            continue
        if cleaned.casefold() not in history_lookup:
            return None, "based_on_not_watched", cleaned
        based.append(cleaned)
    # Quoted phrases are treated as named titles and must also be offered history.
    for quoted in _QUOTED.findall(reason):
        if quoted.strip().casefold() not in history_lookup:
            return None, "quoted_title_not_watched", quoted.strip()
    # Unquoted library titles must be the shown title, offered history, or franchise words
    # of the shown title. One-word titles only match capitalized mid-sentence (or quoted).
    blocked = _contains_library_title(
        reason,
        library_titles,
        shown_title=shown_title,
        allowed_titles=set(history_lookup),
        shown_overview=shown_overview,
        title_matcher=title_matcher,
    )
    if blocked is not None:
        return None, "library_title_not_offered", blocked
    if _RATING_OR_VOTES.search(reason):
        return None, "rating_or_votes", ""
    lowered = reason.casefold()
    if re.search(r"\b(kids?|children)\s+watched\b|\byour\s+(kids?|children)\b", lowered):
        return None, "household_leak", ""
    for pattern in NEUTRAL_LEAK_PATTERNS:
        if pattern.search(reason):
            return None, "household_leak", ""
    for other in other_usernames:
        name = str(other or "").strip()
        if len(name) >= 3 and re.search(rf"\b{re.escape(name)}\b", reason, re.I):
            return None, "other_username", name
    if not history_lookup:
        if based:
            return None, "based_on_not_watched", based[0]
        if _EMPTY_CLAIM.search(reason):
            return None, "empty_history_claim", ""
        if _POPULAR_BOILERPLATE.search(reason):
            return None, "popular_boilerplate", ""
        return (reason, based), "ok", ""
    # With real history the line must lead with the watched title, and household
    # boilerplate is not allowed while a better watched-title line is possible.
    if _HOUSEHOLD.search(reason):
        return None, "household_with_history", ""
    lead_title = _leading_watched_title(reason, history_lookup)
    if lead_title is None:
        return None, "missing_watched_lead", ""
    builtin = _clean_text(builtin_watched_title)
    if builtin and lead_title != builtin.casefold():
        return None, "wrong_builtin_watched_title", builtin
    return (reason, based), "ok", ""


def validate_reason(
    raw: Any,
    *,
    history_titles: Iterable[str],
    other_usernames: Iterable[str] = (),
    library_titles: Iterable[str] = (),
    shown_title: str = "",
    builtin_watched_title: str = "",
    shown_overview: str = "",
    title_matcher: _LibraryTitleMatcher | None = None,
) -> tuple[str, list[str]] | None:
    """Validate one model reason; returns (cleaned reason, based_on_titles) or None."""
    result, _code, _detail = _validate_reason_detail(
        raw,
        history_titles=history_titles,
        other_usernames=other_usernames,
        library_titles=library_titles,
        shown_title=shown_title,
        builtin_watched_title=builtin_watched_title,
        shown_overview=shown_overview,
        title_matcher=title_matcher,
    )
    return result


def parse_reason_answer(
    raw: Any,
    batch: list[dict[str, Any]],
    *,
    history_titles: Iterable[str],
    other_usernames: Iterable[str] = (),
    library_titles: Iterable[str] = (),
    rejection_counts: dict[str, int] | None = None,
    rejection_entries: list[dict[str, str]] | None = None,
    title_matcher: _LibraryTitleMatcher | None = None,
) -> dict[str, dict[str, Any]]:
    counts = rejection_counts if rejection_counts is not None else {}

    def reject(code: str) -> None:
        counts[code] = counts.get(code, 0) + 1

    try:
        payload = _extract_json(raw)
    except (TypeError, ValueError, json.JSONDecodeError):
        reject("bad_json")
        return {}
    items = payload.get("reasons") if isinstance(payload, dict) else None
    if not isinstance(items, list):
        reject("bad_json")
        return {}
    entries = {str(entry["id"]): entry for entry in batch}
    accepted: dict[str, dict[str, Any]] = {}
    answered: set[str] = set()
    for item in items:
        if not isinstance(item, dict):
            reject("invalid_item")
            continue
        entry_id = str(item.get("id") or "").strip()
        entry = entries.get(entry_id)
        if entry is None:
            reject("unknown_id")
            continue
        answered.add(entry_id)
        validated, code, detail = _validate_reason_detail(
            item,
            history_titles=history_titles,
            other_usernames=other_usernames,
            library_titles=library_titles,
            shown_title=str(entry.get("title") or ""),
            builtin_watched_title=str(entry.get("_builtin_watched") or ""),
            shown_overview=str(entry.get("overview") or ""),
            title_matcher=title_matcher,
        )
        if validated is None:
            reject(code)
            if rejection_entries is not None:
                rejection_entries.append({"id": entry_id, "code": code, "detail": detail})
            continue
        reason, based = validated
        accepted[entry_id] = {"reason": reason, "based_on_titles": based}
    for entry_id in entries:
        if entry_id not in answered:
            reject("not_returned")
    return accepted


async def _ask_model(llm: Any, messages: list[dict[str, Any]]) -> tuple[str, int]:
    calls = 1
    raw = await llm.generate_messages(
        messages=messages,
        max_tokens=MAX_OUTPUT_TOKENS,
        temperature=0,
        purpose=None,
    )
    if not str(raw or "").strip():
        logger.warning(
            "List reasons answer was empty at max_tokens=%s (limit too small for a reasoning "
            "model); retrying once at max_tokens=%s.",
            MAX_OUTPUT_TOKENS,
            RETRY_MAX_OUTPUT_TOKENS,
        )
        calls += 1
        raw = await llm.generate_messages(
            messages=messages,
            max_tokens=RETRY_MAX_OUTPUT_TOKENS,
            temperature=0,
            purpose=None,
        )
    return raw, calls


def _store_reason_updates(
    service: Any,
    *,
    suggested_reasons: dict[int, str],
    stremio_reasons: dict[int, str],
) -> None:
    if not suggested_reasons and not stremio_reasons:
        return
    with service.session_scope() as session:
        for row_id, reason in suggested_reasons.items():
            row = session.get(SuggestedMedia, row_id)
            if row is not None:
                payload = _parse_payload(row.payload_json)
                if "list_reason_code" not in payload:
                    payload["list_reason_code"] = row.reasoning or ""
                    row.payload_json = json.dumps(payload, ensure_ascii=True)
                row.reasoning = reason
        for row_id, reason in stremio_reasons.items():
            row = session.get(StremioCatalogItem, row_id)
            if row is None:
                continue
            payload = _parse_payload(row.payload_json)
            if "list_reason_code" not in payload:
                payload["list_reason_code"] = payload.get("reason") or ""
            payload["reason"] = reason
            row.payload_json = json.dumps(payload, ensure_ascii=True)
        session.commit()


def _model_name(settings: Any) -> str:
    model = str(getattr(settings, "llm_model", "") or "").strip()
    provider = str(getattr(settings, "llm_provider", "") or "").strip()
    if provider and model:
        return f"{provider}:{model}"
    return model or provider or "unknown"


def _reason_cache_key(entry: dict[str, Any], model_name: str) -> str:
    payload = {
        "v": REASON_PROMPT_VERSION,
        "model": model_name,
        "id": entry["id"],
        "title": entry["title"],
        "media_type": entry["media_type"],
        "year": entry.get("year"),
        "genres": list(entry.get("genres", [])),
        "overview": entry.get("overview", ""),
        "score_parts": entry.get("score_parts", {}),
        "code_reason": entry.get("code_reason", ""),
        "builtin_watched_title": entry.get("_builtin_watched", ""),
        "watched_titles": list(entry.get("_offered_watched", [])),
        "driving_watched_titles": list(entry.get("_driving_watched", [])),
    }
    text = json.dumps(payload, sort_keys=True, ensure_ascii=True, default=str)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _load_reason_cache(service: Any, cache_keys: Sequence[str]) -> dict[str, dict[str, Any]]:
    keys = [key for key in dict.fromkeys(cache_keys) if key]
    if not keys:
        return {}
    try:
        with service.session_scope() as session:
            rows = list(
                session.scalars(
                    select(ListReasonCache).where(ListReasonCache.cache_key.in_(keys))
                )
            )
    except Exception:  # noqa: BLE001 - cache is an optimization; a bad row must not break a run
        return {}
    result: dict[str, dict[str, Any]] = {}
    for row in rows:
        parsed = _parse_json(row.based_on_json)
        if isinstance(parsed, dict) and parsed.get("status") == "rejected":
            result[str(row.cache_key)] = {
                "status": "rejected",
                "code": str(parsed.get("code") or ""),
                "detail": str(parsed.get("detail") or ""),
                "updated_at": row.updated_at,
            }
            continue
        based = parsed if isinstance(parsed, list) else []
        result[str(row.cache_key)] = {
            "status": "accepted",
            "reason": str(row.reason or ""),
            "based_on_titles": [str(item) for item in based if str(item or "").strip()],
            "updated_at": row.updated_at,
        }
    return result


def _rejected_cache_fresh(updated_at: Any, now: datetime) -> bool:
    if not isinstance(updated_at, datetime):
        return False
    stored = updated_at
    current = now
    if stored.tzinfo is not None and current.tzinfo is None:
        stored = stored.replace(tzinfo=None)
    elif current.tzinfo is not None and stored.tzinfo is None:
        current = current.replace(tzinfo=None)
    age = current - stored
    return timedelta(0) <= age <= timedelta(days=REJECTED_REASON_CACHE_DAYS)


def _save_reason_cache(
    service: Any,
    records: Sequence[dict[str, Any]],
    *,
    now: datetime | None = None,
) -> None:
    if not records:
        return
    timestamp = now or datetime.utcnow()
    try:
        with service.session_scope() as session:
            for record in records:
                cache_key = str(record.get("cache_key") or "")
                if not cache_key:
                    continue
                row = session.scalar(
                    select(ListReasonCache).where(ListReasonCache.cache_key == cache_key)
                )
                if row is None:
                    row = ListReasonCache(cache_key=cache_key)
                    session.add(row)
                row.title_key = str(record.get("title_key") or "")
                row.media_type = str(record.get("media_type") or "")
                row.title = str(record.get("title") or "")
                row.input_hash = cache_key
                row.model = str(record.get("model") or "")
                rejection_code = str(record.get("rejection_code") or "")
                if rejection_code:
                    row.reason = ""
                    row.based_on_json = json.dumps(
                        {
                            "status": "rejected",
                            "code": rejection_code,
                            "detail": str(record.get("rejection_detail") or ""),
                        },
                        ensure_ascii=True,
                    )
                else:
                    row.reason = str(record.get("reason") or "")
                    row.based_on_json = json.dumps(
                        list(record.get("based_on_titles") or []),
                        ensure_ascii=True,
                    )
                row.updated_at = timestamp
            session.commit()
    except Exception as exc:  # noqa: BLE001 - cache save failure must not lose the run
        logger.warning("List reasons cache save skipped: %s", str(exc)[:160])


async def run_list_reasons(
    service: Any,
    *,
    now: datetime | None = None,
    usernames: list[str] | None = None,
    llm: Any = None,
    trigger_source: str = "manual",
    sleep: Any = None,
) -> dict[str, Any]:
    """Decorate already-written list rows with truthful reasons; never reorder or add rows."""
    del sleep
    settings = _settings_of(service)
    if not bool(getattr(settings, "list_reasons_enabled", False)):
        return {"status": "disabled", "summary": "List Reasons is off; code-made reasons remain."}
    if not _provider_configured(settings):
        return {"status": "skipped", "summary": "List Reasons skipped: no LLM provider is configured."}
    llm_client = llm if llm is not None else getattr(service, "llm", None)
    if llm_client is None or not hasattr(llm_client, "generate_messages"):
        return {"status": "skipped", "summary": "List Reasons skipped: the LLM client is not available."}

    with service.session_scope() as session:
        all_names = sorted(
            {
                str(name).strip()
                for name in (
                    list(session.scalars(select(SuggestedMedia.username).distinct()))
                    + list(session.scalars(select(StremioCatalogItem.username).distinct()))
                )
                if str(name or "").strip()
            }
        )
    names = sorted({str(name).strip() for name in usernames if str(name or "").strip()}) if usernames else all_names
    names = [name for name in names if name in all_names]
    if not names:
        return {"status": "success", "summary": "No list rows to decorate.", "detail": {"users": 0, "decorated": 0}}

    with service.session_scope() as session:
        task = service._start_task(session, ENGINE)
    task_id = task.id
    detail: dict[str, Any] = {"trigger": trigger_source}
    counts = {
        "users": 0,
        "shown": 0,
        "decorated": 0,
        "fallback": 0,
        "cached": 0,
        "rejected_cached": 0,
        "calls": 0,
    }
    total_rejections: dict[str, int] = {}
    total_matched_titles: dict[str, int] = {}
    completed_users = 0
    status = "success"
    now_dt = now or datetime.utcnow()
    model_name = _model_name(settings)
    library_context = _load_library_context(service)
    semaphore = asyncio.Semaphore(MAX_CONCURRENT_USERS)

    async def decorate_user(username: str) -> None:
        nonlocal completed_users
        async with semaphore:
            entries = _shown_entries(service, username)
            if not entries:
                return
            counts["users"] += 1
            counts["shown"] += len(entries)
            for entry in entries:
                record = _entry_record(entry, library_context)
                entry["genres"] = (
                    sorted(str(genre) for genre in (record.get("genres") or set()) if str(genre).strip())
                    if record
                    else []
                )
            eligible = collect_own_history(service, username, context=library_context)
            drivers_by_entry, offered_by_entry, offered_global = _offered_watched(
                entries,
                eligible,
                library_context,
            )
            for entry in entries:
                entry_id = str(entry.get("id") or "")
                entry["_driving_watched"] = drivers_by_entry.get(entry_id, [])
                entry["_offered_watched"] = offered_by_entry.get(entry_id, [])
            with service.session_scope() as session:
                other_usernames = [
                    str(name)
                    for name in session.scalars(select(PlaybackSession.username).distinct())
                    if str(name or "").strip() and str(name).strip() != username
                ]
            cache_keys = {
                str(entry["id"]): _reason_cache_key(entry, model_name)
                for entry in entries
            }
            cached_rows = _load_reason_cache(service, list(cache_keys.values()))
            reasons_by_id: dict[str, str] = {}
            missing_entries: list[dict[str, Any]] = []
            entries_by_id = {str(entry["id"]): entry for entry in entries}
            for entry in entries:
                entry_id = str(entry["id"])
                cached = cached_rows.get(cache_keys[entry_id])
                if cached:
                    if cached.get("status") == "rejected":
                        if _rejected_cache_fresh(cached.get("updated_at"), now_dt):
                            counts["rejected_cached"] += 1
                            continue
                    else:
                        # A cache hit means title + reason inputs did not change and the
                        # stored answer was already validated; skip validation for speed.
                        cached_reason = str(cached.get("reason") or "").strip()
                        if cached_reason:
                            reasons_by_id[entry_id] = cached_reason
                            counts["cached"] += 1
                            continue
                missing_entries.append(entry)
            user_rejections: dict[str, int] = {}
            user_matched_titles: dict[str, int] = {}
            user_rejection_entries: list[dict[str, str]] = []
            cache_records: list[dict[str, Any]] = []
            batches = [
                missing_entries[pos : pos + BATCH_SIZE]
                for pos in range(0, len(missing_entries), BATCH_SIZE)
            ]
            for batch in batches:
                counts["calls"] += 1
                messages = build_reason_messages(batch, offered_global)
                try:
                    raw, calls = await _ask_model(llm_client, messages)
                    counts["calls"] += max(0, calls - 1)
                except Exception as exc:  # noqa: BLE001 - a model outage must leave code reasons
                    logger.warning("List Reasons batch failed user=%s reason=%s", username, str(exc)[:160])
                    user_rejections["model_error"] = user_rejections.get("model_error", 0) + len(batch)
                    continue
                accepted = parse_reason_answer(
                    raw,
                    batch,
                    history_titles=offered_global,
                    other_usernames=other_usernames,
                    library_titles=library_context.get("known_titles", []),
                    rejection_counts=user_rejections,
                    rejection_entries=user_rejection_entries,
                    title_matcher=library_context.get("title_matcher"),
                )
                for entry in batch:
                    entry_id = str(entry["id"])
                    value = accepted.get(entry_id)
                    if value is None:
                        continue
                    reasons_by_id[entry_id] = value["reason"]
                    cache_records.append(
                        {
                            "cache_key": cache_keys[entry_id],
                            "title_key": entry_id,
                            "media_type": str(entry.get("media_type") or ""),
                            "title": str(entry.get("title") or ""),
                            "model": model_name,
                            "reason": value["reason"],
                            "based_on_titles": value.get("based_on_titles", []),
                        }
                    )
            for rejection in user_rejection_entries:
                entry_id = str(rejection.get("id") or "")
                entry = entries_by_id.get(entry_id)
                if entry is None:
                    continue
                cache_records.append(
                    {
                        "cache_key": cache_keys[entry_id],
                        "title_key": entry_id,
                        "media_type": str(entry.get("media_type") or ""),
                        "title": str(entry.get("title") or ""),
                        "model": model_name,
                        "rejection_code": str(rejection.get("code") or ""),
                        "rejection_detail": str(rejection.get("detail") or ""),
                    }
                )
                detail_title = str(rejection.get("detail") or "").strip()
                if detail_title:
                    user_matched_titles[detail_title] = user_matched_titles.get(detail_title, 0) + 1
            if user_rejections or user_matched_titles:
                logger.warning(
                    "List reasons rejection counts user=%s counts=%s matched_titles=%s",
                    username,
                    json.dumps(user_rejections, sort_keys=True),
                    json.dumps(user_matched_titles, sort_keys=True),
                )
                for code, count in user_rejections.items():
                    total_rejections[code] = total_rejections.get(code, 0) + int(count)
                for title, count in user_matched_titles.items():
                    total_matched_titles[title] = total_matched_titles.get(title, 0) + int(count)
            _save_reason_cache(service, cache_records, now=now_dt)
            suggested_updates: dict[int, str] = {}
            stremio_updates: dict[int, str] = {}
            for entry in entries:
                reason = reasons_by_id.get(entry["id"])
                if reason:
                    counts["decorated"] += 1
                    for row_id in entry.get("suggested_ids", []):
                        suggested_updates[int(row_id)] = reason
                    for row_id in entry.get("stremio_ids", []):
                        stremio_updates[int(row_id)] = reason
                else:
                    counts["fallback"] += 1
                    fallback = _group_reason_fallback(entry.get("score_parts", {}), entry.get("code_reason", ""))
                    for row_id in entry.get("suggested_ids", []):
                        suggested_updates[int(row_id)] = fallback
                    for row_id in entry.get("stremio_ids", []):
                        stremio_updates[int(row_id)] = fallback
            _store_reason_updates(
                service,
                suggested_reasons=suggested_updates,
                stremio_reasons=stremio_updates,
            )
            completed_users += 1
            service._update_task(
                task_id,
                status="running",
                summary=f"Decorated {counts['decorated']} of {counts['shown']} shown title(s).",
                progress_current=completed_users,
                progress_total=len(names),
                current_label=username[:120],
                detail_payload={
                    **detail,
                    **counts,
                    "rejections": dict(total_rejections),
                    "matched_titles": dict(total_matched_titles),
                },
            )

    try:
        await asyncio.gather(*(decorate_user(name) for name in names))
        rejected_total = sum(total_rejections.values())
        summary = (
            f"List reasons: {counts['decorated']} decorated ({counts['cached']} cached), "
            f"{counts['fallback']} kept code-made reason(s) across {counts['users']} account(s), "
            f"{counts['calls']} model call(s), {rejected_total} rejected, "
            f"{counts['rejected_cached']} recent rejection(s) remembered."
        )
        service._update_task(
            task_id,
            status=status,
            summary=summary,
            progress_current=counts["users"],
            progress_total=len(names),
            current_label="",
            detail_payload={
                **detail,
                **counts,
                "rejections": dict(total_rejections),
                "matched_titles": dict(total_matched_titles),
            },
            finished=True,
        )
    except Exception as exc:  # noqa: BLE001
        summary = f"List Reasons failed: {str(exc)[:300]}"
        logger.exception("List Reasons failed")
        service._update_task(
            task_id,
            status="failed",
            summary=summary,
            current_label="",
            detail_payload={
                **detail,
                **counts,
                "rejections": dict(total_rejections),
                "matched_titles": dict(total_matched_titles),
            },
            finished=True,
        )
        raise
    return {
        "status": status,
        "summary": summary,
        "detail": {
            **detail,
            **counts,
            "rejections": dict(total_rejections),
            "matched_titles": dict(total_matched_titles),
        },
    }


def build_snapshot(service: Any) -> dict[str, Any]:
    settings = _settings_of(service)
    with service.session_scope() as session:
        suggested = len(list(session.scalars(select(SuggestedMedia.id))))
        stremio = len(list(session.scalars(select(StremioCatalogItem.id))))
    return {
        "enabled": bool(getattr(settings, "list_reasons_enabled", False)),
        "llm_configured": _provider_configured(settings),
        "suggested_rows": suggested,
        "stremio_rows": stremio,
        "task": service.get_task_snapshot(ENGINE),
    }


__all__ = [
    "BATCH_SIZE",
    "ENGINE",
    "MAX_OUTPUT_TOKENS",
    "MAX_REASON_CHARS",
    "RETRY_MAX_OUTPUT_TOKENS",
    "build_reason_messages",
    "build_snapshot",
    "collect_own_history",
    "collect_own_history_titles",
    "parse_reason_answer",
    "run_list_reasons",
    "validate_reason",
]
