"""Shared V-041 data contract helpers (keys, timestamps, schema names).

The consumed-data contract lives at `.fleet/briefs/V-041-interface.md`. Both the producers in
this repo and the scoring/judge consumers must use these exact helpers so title keys, episode
keys and timestamps match.
"""

from __future__ import annotations

import math
import re
from datetime import datetime
from typing import Any, Iterable

VIEWING_SCHEMA = "vanguarr.v041.viewing.v1"
FACTS_SCHEMA = "vanguarr.v041.facts.v1"
JUDGE_EXPORT_SCHEMA = "vanguarr.v041.judge_export.v1"

MEDIA_TYPES = ("movie", "tv")


def v041_slug(title: Any) -> str:
    """Contract slug: lower-case alphanumeric words joined by '-', capped at 80 characters."""
    return re.sub(r"[^a-z0-9]+", "-", str(title or "").casefold()).strip("-")[:80]


def v041_normalize_media_type(value: Any) -> str:
    normalized = str(value or "").strip().casefold()
    if normalized in {"movie", "movies", "film"}:
        return "movie"
    if normalized in {"tv", "show", "shows", "series", "episode"}:
        return "tv"
    return ""


def v041_title_key(media_type: Any, tmdb_id: Any = None, title: Any = None) -> str:
    """Canonical join key: `{media_type}:{tmdb_id}` with a TMDb id, else `{media_type}:slug:{slug}`."""
    kind = v041_normalize_media_type(media_type) or "movie"
    try:
        number = int(tmdb_id) if tmdb_id not in (None, "") else 0
    except (TypeError, ValueError):
        number = 0
    if number > 0:
        return f"{kind}:{number}"
    return f"{kind}:slug:{v041_slug(title)}"


def v041_episode_key(title_key: str, item_id: Any) -> str:
    """Opaque episode key in the agreed item form: `{title_key}:item:{jellyfin_item_id}`."""
    return f"{title_key}:item:{str(item_id or '').strip()}"


def v041_timestamp(value: datetime | None) -> str | None:
    """Whole-second UTC ISO-8601 with Z, the only timestamp format the contract accepts."""
    if value is None:
        return None
    return value.replace(microsecond=0).isoformat(sep="T") + "Z"


def v041_share_sum(values: Iterable[Any]) -> float | None:
    """Sum finish shares of separate sittings of one item, capped at 1.0."""
    total = 0.0
    seen = False
    for raw in values:
        if raw in (None, ""):
            continue
        try:
            share = float(raw)
        except (TypeError, ValueError):
            continue
        if not math.isfinite(share):
            continue
        seen = True
        total += max(0.0, min(1.0, share))
    if not seen:
        return None
    return round(min(1.0, total), 3)


def v041_parse_timestamp(value: Any) -> datetime | None:
    """Parse an ISO-8601 timestamp (with Z, offset, or naive treated as UTC) into naive UTC."""
    text = str(value or "").strip()
    if not text:
        return None
    cleaned = text.replace("Z", "+00:00")
    if "." in cleaned:
        head, _, tail = cleaned.partition(".")
        offset = ""
        if "+" in tail:
            offset = "+" + tail.split("+", 1)[1]
        elif "-" in tail:
            offset = "-" + tail.split("-", 1)[1]
        cleaned = head + offset
    try:
        parsed = datetime.fromisoformat(cleaned)
    except ValueError:
        return None
    if parsed.tzinfo is not None:
        from datetime import timezone as _timezone

        parsed = parsed.astimezone(_timezone.utc).replace(tzinfo=None)
    return parsed
