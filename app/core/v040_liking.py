from __future__ import annotations

from typing import Any

from app.core.v040_candidates import _parse_timestamp


DROP_LIKING_FLOOR = -0.2
DROP_LIKING_CEILING = -0.05


def _clamp(value: float, low: float = 0.0, high: float = 1.0) -> float:
    return max(low, min(high, value))


def _number(value: Any) -> float | None:
    if value in (None, ""):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _integer(value: Any) -> int:
    number = _number(value)
    return int(number) if number is not None else 0


def liking_score_from_title(entry: dict[str, Any]) -> float | None:
    """One graded score per viewing-record title; unknown stays unknown.

    Finished titles score high, paused titles score moderately, clear drops are
    mildly negative, and rewatches add a small bonus. Inputs match the output of
    V-040 part 1's build_viewing_record title stats.
    """

    if not isinstance(entry, dict):
        return None
    status = str(entry.get("status") or "unknown").strip().lower()
    share = _number(entry.get("share_finished"))
    finished_sessions = _integer(entry.get("finished_sessions"))
    rewatches = _integer(entry.get("rewatches"))
    if status == "unknown" and share is None and finished_sessions <= 0:
        return None
    if status == "dropped":
        progress = _clamp(share if share is not None else 0.0)
        return round(DROP_LIKING_FLOOR + (DROP_LIKING_CEILING - DROP_LIKING_FLOOR) * progress, 3)
    if share is not None:
        base = _clamp(share)
    elif status == "finished" or finished_sessions > 0:
        base = 1.0
    elif status == "paused":
        base = 0.5
    else:
        base = 0.0
    score = 0.75 * base
    if status == "finished" or finished_sessions > 0:
        score += 0.15
    if status == "paused":
        score -= 0.08
    score += min(0.12, 0.04 * max(0, rewatches))
    return round(_clamp(score), 3)


def _title_entry(entry: dict[str, Any]) -> dict[str, Any] | None:
    if not isinstance(entry, dict):
        return None
    media_type = str(entry.get("media_type") or "").strip().lower()
    title = str(entry.get("title") or "").strip()
    if media_type not in {"movie", "tv"} or not title:
        return None
    liking = liking_score_from_title(entry)
    if liking is None:
        return None
    status = str(entry.get("status") or "unknown").strip().lower()
    share = _number(entry.get("share_finished"))
    finished_sessions = _integer(entry.get("finished_sessions"))
    # Expected enjoyment target: share watched derived from the viewing record's
    # finish share (or 1.0/0.5 for finished/paused when no share is available);
    # liking_score keeps the graded signal including the mild negative drop.
    share_watched = _clamp(share if share is not None else (1.0 if status in {"finished"} or finished_sessions > 0 else 0.5 if status == "paused" else 0.0))
    return {
        "media_type": media_type,
        "title": title,
        "first_watched": entry.get("first_watched"),
        "last_watched": entry.get("last_watched"),
        "status": str(entry.get("status") or "unknown"),
        "share_finished": share,
        "share_watched": round(share_watched, 3),
        "liking_score": liking,
        "finished_sessions": _integer(entry.get("finished_sessions")),
        "rewatches": _integer(entry.get("rewatches")),
        "episodes_per_sitting": _number(entry.get("episodes_per_sitting")),
        "minutes": _number(entry.get("minutes")),
    }


def _people_titles(
    viewing_record: dict[str, Any] | None,
    username: str | None = None,
) -> list[dict[str, Any]]:
    if not isinstance(viewing_record, dict):
        return []
    people = viewing_record.get("people")
    if isinstance(people, dict):
        if username:
            for name, payload in people.items():
                if str(name).strip().casefold() == str(username).strip().casefold():
                    titles = payload.get("titles") if isinstance(payload, dict) else []
                    return titles if isinstance(titles, list) else []
            return []
        titles: list[dict[str, Any]] = []
        for payload in people.values():
            if isinstance(payload, dict) and isinstance(payload.get("titles"), list):
                titles.extend(payload["titles"])
        return titles
    titles = viewing_record.get("titles")
    return titles if isinstance(titles, list) else []


def viewing_record_lookup(
    viewing_record: dict[str, Any] | None,
    *,
    username: str | None = None,
    cutoff_ts: float | None = None,
) -> dict[str, dict[str, Any]]:
    """Map ``media_type:title`` to viewing-record liking/enjoyment details."""

    lookup: dict[str, dict[str, Any]] = {}
    for raw in _people_titles(viewing_record, username):
        entry = _title_entry(raw)
        if entry is None:
            continue
        if cutoff_ts is not None:
            last_watched = _parse_timestamp(
                entry.get("last_watched") or entry.get("first_watched")
            )
            if last_watched > cutoff_ts:
                continue
        key = f"{entry['media_type']}:{entry['title'].strip().casefold()}"
        lookup[key] = entry
    return lookup


def viewing_record_title_entries(
    viewing_record: dict[str, Any] | None,
    *,
    username: str | None = None,
) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    for raw in _people_titles(viewing_record, username):
        entry = _title_entry(raw)
        if entry is not None:
            entries.append(entry)
    return entries


__all__ = [
    "liking_score_from_title",
    "viewing_record_lookup",
    "viewing_record_title_entries",
]
