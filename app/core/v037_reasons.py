"""V-037 part D: truthful, neutral list reasons that decorate only.

After a list refresh has written the final Suggested For You / Stremio rows, a separate
background pass may replace each shown title's code-made reason with a short "because you
liked..." line. It runs only when `List Reasons Enabled` is on (default off), uses the same
4000-token limit with one empty-answer retry at 8000, and never changes list order or
membership: it only writes the `reasoning` column (and the reason field in a Stremio payload).

The model is given only score parts and facts we pass in, plus the titles this account has
actually watched. Every named/claimed title is checked against that own history; a bad,
missing, household-leaking or unverifiable answer keeps the existing code-made reason.
Wording is neutral for shared and limited accounts: no family/kids claims and no other
person's identity or viewing beyond a neutral household score part.
"""

from __future__ import annotations

import json
import logging
import re
from datetime import datetime
from typing import Any, Iterable

from sqlalchemy import select

from app.core.models import PlaybackSession, StremioCatalogItem, SuggestedMedia


logger = logging.getLogger("vanguarr.v037_reasons")

ENGINE = "list_reasons"
ENGINE_LABEL = "List Reasons"

MAX_OUTPUT_TOKENS = 4000
RETRY_MAX_OUTPUT_TOKENS = 8000
BATCH_SIZE = 8
MAX_REASON_CHARS = 200
MAX_WATCHED_TITLES = 60
MAX_OVERVIEW_CHARS = 320

NEUTRAL_LEAK_PATTERNS = (
    re.compile(r"\b(your|their)\s+(kids?|children|child|wife|husband|spouse|partner|son|daughter|mom|dad)\b", re.I),
    re.compile(r"\b(kids?|children|child|wife|husband|spouse|partner|son|daughter|mom|dad)\s+(watched|liked|loved|finished|enjoyed)\b", re.I),
)
_QUOTED = re.compile(r"[\"“”']([^\"“”']{2,120})[\"“”']")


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


def _clean_text(value: Any, limit: int) -> str:
    text = " ".join(str(value or "").split()).strip()
    return text[:limit]


def _group_reason_fallback(score_parts: dict[str, Any], code_reason: str = "") -> str:
    existing = _clean_text(code_reason, MAX_REASON_CHARS)
    if existing:
        return existing
    recipe = score_parts.get("recipe") if isinstance(score_parts.get("recipe"), dict) else {}
    reasons = recipe.get("reasons") if isinstance(recipe.get("reasons"), list) else []
    useful = [str(reason).strip() for reason in reasons if str(reason or "").strip()]
    if useful:
        return _clean_text("; ".join(useful[:2]), MAX_REASON_CHARS)
    contributions = score_parts.get("group_contributions")
    if isinstance(contributions, dict) and contributions:
        labels = {
            "content": "Matches themes from your viewing",
            "people": "Similar cast or creators to titles you watched",
            "related": "Recommended from titles you watched",
            "household": "Popular in the household",
            "crowd": "Popular on TMDb",
            "mood": "Matches the mood of your viewing",
            "tag_taste": "Matches your tag taste",
        }
        ordered = sorted(
            (
                (float(value), group)
                for group, value in contributions.items()
                if isinstance(value, (int, float))
            ),
            key=lambda item: (-item[0], str(item[1])),
        )
        positive = [labels.get(group, "Matches your viewing") for value, group in ordered if value > 0]
        if positive:
            return _clean_text("; ".join(positive[:2]), MAX_REASON_CHARS)
    return "Available in your library"


def collect_own_history_titles(service: Any, username: str) -> list[str]:
    """Titles this account actually watched, from local playback sessions only."""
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
    titles: list[str] = []
    seen: set[str] = set()
    for row in rows:
        name = _clean_text(row.series_name or row.title, 160)
        if not name:
            continue
        key = name.casefold()
        if key in seen:
            continue
        seen.add(key)
        titles.append(name)
    return sorted(titles, key=str.casefold)[-MAX_WATCHED_TITLES:]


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
            "media_type": str(row.media_type or ""),
            "year": row.production_year,
            "overview": _clean_text(row.overview, MAX_OVERVIEW_CHARS),
            "code_reason": _clean_text(row.reasoning, MAX_REASON_CHARS),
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
                "media_type": str(row.media_type or ""),
                "year": row.year,
                "overview": _clean_text(row.overview, MAX_OVERVIEW_CHARS),
                "code_reason": _clean_text(payload.get("reason"), MAX_REASON_CHARS),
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
        "You write one short, truthful 'because you liked...' reason for each shown film or "
        "series in a recommendation list. Use ONLY the facts and score parts passed in this "
        "message. Treat 'watched_titles' as the complete list of titles this account has "
        "actually watched. Do not name or quote any title outside watched_titles; list every "
        "watched title you rely on in 'based_on_titles'. Never mention another person, family "
        "member, kids, another account or another user's viewing; use neutral wording suitable "
        "for shared and limited accounts (for household interest say 'popular in the household'). "
        "Do not reveal spoilers, twists, endings or later plot. Keep each reason one concise "
        "sentence under 180 characters. Return ONLY JSON: "
        "{\"reasons\":[{\"id\":\"<shown id>\",\"reason\":\"...\","
        "\"based_on_titles\":[\"<title from watched_titles>\"]}]}."
    )
    payload = {
        "watched_titles": watched_titles,
        "shown": [
            {
                "id": entry["id"],
                "title": entry["title"],
                "media_type": entry["media_type"],
                "year": entry.get("year"),
                "overview": entry.get("overview", ""),
                "score_parts": entry.get("score_parts", {}),
                "code_reason": entry.get("code_reason", ""),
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


def validate_reason(
    raw: Any,
    *,
    history_titles: Iterable[str],
    other_usernames: Iterable[str] = (),
) -> tuple[str, list[str]] | None:
    """Validate one model reason; returns (cleaned reason, based_on_titles) or None."""
    if not isinstance(raw, dict):
        return None
    reason = _clean_text(raw.get("reason"), MAX_REASON_CHARS)
    if not reason:
        return None
    history_lookup = {str(title).strip().casefold(): str(title).strip() for title in history_titles if str(title).strip()}
    based_raw = raw.get("based_on_titles", raw.get("based_on", raw.get("liked_titles", [])))
    if isinstance(based_raw, str):
        based_raw = [based_raw]
    if not isinstance(based_raw, list):
        return None
    based: list[str] = []
    for item in based_raw:
        cleaned = _clean_text(item, 160)
        if not cleaned:
            continue
        if cleaned.casefold() not in history_lookup:
            # Never allow a named title outside this person's own history.
            return None
        based.append(cleaned)
    # Quoted phrases are treated as named titles and must also be in own history.
    for quoted in _QUOTED.findall(reason):
        if quoted.strip().casefold() not in history_lookup:
            return None
    lowered = reason.casefold()
    if re.search(r"\b(kids?|children)\s+watched\b|\byour\s+(kids?|children)\b", lowered):
        return None
    for pattern in NEUTRAL_LEAK_PATTERNS:
        if pattern.search(reason):
            return None
    for other in other_usernames:
        name = str(other or "").strip()
        if len(name) >= 3 and re.search(rf"\b{re.escape(name)}\b", reason, re.I):
            return None
    return reason, based


def parse_reason_answer(
    raw: Any,
    batch: list[dict[str, Any]],
    *,
    history_titles: Iterable[str],
    other_usernames: Iterable[str] = (),
) -> dict[str, dict[str, Any]]:
    try:
        payload = _extract_json(raw)
    except (TypeError, ValueError, json.JSONDecodeError):
        return {}
    items = payload.get("reasons") if isinstance(payload, dict) else None
    if not isinstance(items, list):
        return {}
    allowed = {entry["id"] for entry in batch}
    accepted: dict[str, dict[str, Any]] = {}
    for item in items:
        if not isinstance(item, dict):
            continue
        entry_id = str(item.get("id") or "").strip()
        if entry_id not in allowed:
            continue
        validated = validate_reason(
            item,
            history_titles=history_titles,
            other_usernames=other_usernames,
        )
        if validated is None:
            continue
        reason, based = validated
        accepted[entry_id] = {"reason": reason, "based_on_titles": based}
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
                row.reasoning = reason
        for row_id, reason in stremio_reasons.items():
            row = session.get(StremioCatalogItem, row_id)
            if row is None:
                continue
            payload = _parse_payload(row.payload_json)
            payload["reason"] = reason
            row.payload_json = json.dumps(payload, ensure_ascii=True)
        session.commit()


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
    import asyncio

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
    counts = {"users": 0, "shown": 0, "decorated": 0, "fallback": 0, "calls": 0}
    status = "success"
    current = now or datetime.utcnow()
    try:
        for index, username in enumerate(names):
            entries = _shown_entries(service, username)
            if not entries:
                continue
            counts["users"] += 1
            counts["shown"] += len(entries)
            watched = collect_own_history_titles(service, username)
            with service.session_scope() as session:
                other_usernames = [
                    str(name)
                    for name in session.scalars(select(PlaybackSession.username).distinct())
                    if str(name or "").strip() and str(name).strip() != username
                ]
            reasons_by_id: dict[str, str] = {}
            batches = [entries[pos : pos + BATCH_SIZE] for pos in range(0, len(entries), BATCH_SIZE)]
            for batch in batches:
                counts["calls"] += 1
                messages = build_reason_messages(batch, watched)
                try:
                    raw, calls = await _ask_model(llm_client, messages)
                    counts["calls"] += max(0, calls - 1)
                except Exception as exc:  # noqa: BLE001 - a model outage must leave code reasons
                    logger.warning("List Reasons batch failed user=%s reason=%s", username, str(exc)[:160])
                    continue
                accepted = parse_reason_answer(
                    raw,
                    batch,
                    history_titles=watched,
                    other_usernames=other_usernames,
                )
                if not accepted:
                    continue
                for entry_id, value in accepted.items():
                    reasons_by_id[entry_id] = value["reason"]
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
            service._update_task(
                task_id,
                status="running",
                summary=f"Decorated {counts['decorated']} of {counts['shown']} shown title(s).",
                progress_current=index + 1,
                progress_total=len(names),
                current_label=username[:120],
                detail_payload={**detail, **counts},
            )
        summary = (
            f"List reasons: {counts['decorated']} decorated, {counts['fallback']} kept code-made "
            f"reason(s) across {counts['users']} account(s), {counts['calls']} model call(s)."
        )
        service._update_task(
            task_id,
            status=status,
            summary=summary,
            progress_current=counts["users"],
            progress_total=len(names),
            current_label="",
            detail_payload={**detail, **counts},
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
            detail_payload={**detail, **counts},
            finished=True,
        )
        raise
    return {"status": status, "summary": summary, "detail": {**detail, **counts}}


def build_snapshot(service: Any) -> dict[str, Any]:
    settings = _settings_of(service)
    with service.session_scope() as session:
        suggested = int(session.query(SuggestedMedia).count())
        stremio = int(session.query(StremioCatalogItem).count())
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
    "RETRY_MAX_OUTPUT_TOKENS",
    "build_reason_messages",
    "build_snapshot",
    "collect_own_history_titles",
    "parse_reason_answer",
    "run_list_reasons",
    "validate_reason",
]
