"""V-040 part 1: the local viewing record, and V-040 part 6: what the lists showed.

Playback sessions come from the Jellyfin Playback Reporting plugin when that plugin is installed
and reachable over its HTTP API, and from Jellyfin's own active-session feed when the plugin is
absent. Jellyfin's database files are never opened. Rows are cleaned (negative durations, live TV,
autoplay chains, tiny sessions), kept locally for a retention window, and aggregated per person
and title. The suggestion and Stremio list snapshots record what they showed so a later play can
be linked back to it.
"""

from __future__ import annotations

import asyncio

import json
import logging
import re
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Iterable, Sequence
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from sqlalchemy import delete, func, select
from sqlalchemy.orm import Session

from app.api.base import ClientConfigError, ExternalServiceError
from app.core.models import (
    LibraryMedia,
    ListImpression,
    PlaybackSession,
    ViewingRecordState,
)
from app.core.v041_contract import v041_share_sum

logger = logging.getLogger("vanguarr.viewing_record")

ENGINE = "viewing_record"
ENGINE_LABEL = "Viewing Record"

TICKS_PER_SECOND = 10_000_000
TINY_SESSION_SECONDS = 60
AUTOPLAY_GAP_SECONDS = 120
SITTING_GAP_SECONDS = 3 * 3600
FINISHED_SHARE = 0.9
PAUSED_SHARE = 0.05
DROPPED_AFTER_DAYS = 30

PLUGIN_SOURCE = "playback_reporting"
OWN_SOURCE = "vanguarr"
PLUGIN_CURSOR_KEY = "playback_reporting_rowid"
PLUGIN_STATUS_KEY = "playback_reporting_status"
PLUGIN_IMPORT_KEY = "playback_reporting_import"
LAST_SOURCE_KEY = "last_source"

PLUGIN_PAGE_SIZE = 500
MAX_PLUGIN_ROWS_PER_RUN = 4000
PLUGIN_BUSY_RETRY_SECONDS = 1.0
MAX_ITEM_LOOKUP_BATCH = 50
MAX_ITEM_LOOKUPS_PER_RUN = 300  # legacy cap kept for callers; None (default) fills to completion
LOOKUP_PAUSE_SECONDS = 0.05
MAX_IMPRESSION_CHECKS_PER_RUN = 500
IMPRESSION_PLAY_WINDOW_DAYS = 120

LIVE_TV_ITEM_TYPES = frozenset(
    {
        "tvchannel",
        "livetvchannel",
        "program",
        "tvprogram",
        "livetvprogram",
        "recording",
        "livetvrecording",
    }
)

SUGGESTED_LIST_KEY_BY_MEDIA = {"movie": "suggested_movies", "tv": "suggested_shows"}
STREMIO_LIST_KEY_BY_MEDIA = {"movie": "stremio_movies", "tv": "stremio_shows"}

PLUGIN_COLUMN_ALIASES = {
    "rowid": "rowid",
    "datecreated": "datecreated",
    "userid": "userid",
    "itemid": "itemid",
    "itemtype": "itemtype",
    "itemname": "itemname",
    "playbackmethod": "playbackmethod",
    "clientname": "clientname",
    "devicename": "devicename",
    "playduration": "playduration",
}


class PluginUnavailable(RuntimeError):
    """Raised when the Playback Reporting plugin is not installed or not usable over HTTP."""


class PluginBusy(RuntimeError):
    """Raised when the Playback Reporting plugin still answers HTTP 500 database-is-locked.

    A busy answer is not a failure: the run is skipped quietly and the next scheduled run
    tries again.
    """


def _is_plugin_busy_error(text: str) -> bool:
    lowered = str(text or "").casefold()
    return "database is locked" in lowered or "database table is locked" in lowered


async def _playback_reporting_query_with_retry(client: Any, query: str) -> dict[str, Any]:
    """Run one Playback Reporting query; a busy (500 database is locked) answer retries once."""
    try:
        return await client.playback_reporting_query(query)
    except ExternalServiceError as exc:
        if not _is_plugin_busy_error(str(exc)):
            raise
        logger.info("Playback Reporting answered busy (database is locked); retrying once.")
        await asyncio.sleep(PLUGIN_BUSY_RETRY_SECONDS)
        try:
            return await client.playback_reporting_query(query)
        except ExternalServiceError as retry_exc:
            if _is_plugin_busy_error(str(retry_exc)):
                raise PluginBusy(f"Playback Reporting is busy ({str(retry_exc)[:160]}).") from retry_exc
            raise


# ---------------------------------------------------------------------------
# Small helpers


def _settings_of(service: Any) -> Any:
    settings = service.settings
    if hasattr(settings, "snapshot"):
        return settings.snapshot()
    return settings


def _timezone_of(settings: Any) -> ZoneInfo:
    name = str(getattr(settings, "timezone", "UTC") or "UTC").strip() or "UTC"
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError):
        return ZoneInfo("UTC")


def _utc_from_local(local_value: datetime, tz: ZoneInfo) -> datetime:
    return local_value.replace(tzinfo=tz).astimezone(ZoneInfo("UTC")).replace(tzinfo=None)


def _local_from_utc(utc_value: datetime, tz: ZoneInfo) -> datetime:
    return utc_value.replace(tzinfo=ZoneInfo("UTC")).astimezone(tz).replace(tzinfo=None)


def normalize_item_id(value: Any) -> str:
    """Canonical dashed lowercase Jellyfin item id (the plugin writes ids without dashes)."""
    raw = str(value or "").strip().lower()
    if not raw:
        return ""
    if "-" in raw:
        return raw
    if re.fullmatch(r"[0-9a-f]{32}", raw):
        return f"{raw[0:8]}-{raw[8:12]}-{raw[12:16]}-{raw[16:20]}-{raw[20:32]}"
    return raw


def title_slug(title: Any) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", str(title or "").casefold()).strip("-")
    return slug[:80]


def classify_item_type(item_type: Any) -> str:
    normalized = str(item_type or "").strip().casefold()
    if normalized == "movie":
        return "movie"
    if normalized == "episode":
        return "episode"
    if normalized in LIVE_TV_ITEM_TYPES:
        return "live_tv"
    return "other"


def impression_title_key(*, media_type: str, title: str, tmdb_id: Any = None) -> str:
    tmdb = _coerce_int(tmdb_id)
    if tmdb:
        return f"tmdb:{tmdb}"
    return f"name:{media_type}:{title_slug(title)}"


def _coerce_int(value: Any) -> int | None:
    if value in (None, ""):
        return None
    try:
        number = int(float(str(value).strip()))
    except (TypeError, ValueError):
        return None
    return number if number > 0 else None


def _normalize_media_type(value: Any) -> str:
    normalized = str(value or "").strip().casefold()
    if normalized in {"movie", "movies", "film"}:
        return "movie"
    if normalized in {"tv", "show", "shows", "series", "episode"}:
        return "tv"
    return ""


def _parse_plugin_timestamp(raw: Any, tz: ZoneInfo) -> datetime | None:
    text = str(raw or "").strip()
    if not text:
        return None
    cleaned = text.split(".")[0].replace("T", " ")
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            local_value = datetime.strptime(cleaned, fmt)
        except ValueError:
            continue
        return _utc_from_local(local_value, tz)
    return None


# ---------------------------------------------------------------------------
# State rows


def _read_state(session: Session, key: str) -> str:
    row = session.get(ViewingRecordState, key)
    return str(row.value) if row is not None else ""


def _write_state(session: Session, key: str, value: str) -> None:
    row = session.get(ViewingRecordState, key)
    if row is None:
        session.add(ViewingRecordState(key=key, value=value))
    else:
        row.value = value
        row.updated_at = datetime.utcnow()


# ---------------------------------------------------------------------------
# Playback Reporting plugin import


def build_plugin_query(cursor: int, limit: int | None = None) -> str:
    """Read-only query over the plugin's own PlaybackActivity table; cursor/limit are ints only."""
    safe_cursor = max(0, int(cursor))
    if limit is None:
        limit = PLUGIN_PAGE_SIZE
    safe_limit = max(1, min(PLUGIN_PAGE_SIZE, int(limit)))
    return (
        "SELECT rowid AS RowId, DateCreated, UserId, ItemId, ItemType, ItemName, "
        "PlaybackMethod, ClientName, DeviceName, PlayDuration FROM PlaybackActivity "
        f"WHERE rowid > {safe_cursor} ORDER BY rowid ASC LIMIT {safe_limit}"
    )


def _plugin_payload_rows(payload: dict[str, Any], cursor: int) -> tuple[list[dict[str, str]], int]:
    """Return (rows by column name, highest rowid seen) or raise PluginUnavailable."""
    message = str(payload.get("message") or "").strip()
    columns = payload.get("colums")
    results = payload.get("results")
    if not isinstance(columns, list) or not isinstance(results, list):
        raise PluginUnavailable(
            f"The Playback Reporting plugin answered without a query result ({message[:200] or 'no message'})."
        )
    if "error running query" in message.casefold():
        # A missing table means the plugin is installed but has not recorded anything yet.
        if "no such table" in message.casefold():
            return [], cursor
        raise PluginUnavailable(f"The Playback Reporting plugin refused the query: {message[:200]}")
    if not results and "no data returned" in message.casefold():
        return [], cursor
    lowered = [PLUGIN_COLUMN_ALIASES.get(str(name or "").strip().casefold(), "") for name in columns]
    if "rowid" not in lowered or "datecreated" not in lowered:
        raise PluginUnavailable("The Playback Reporting plugin did not answer with playback rows.")
    rows: list[dict[str, str]] = []
    highest = cursor
    for raw_row in results:
        if not isinstance(raw_row, list):
            continue
        row: dict[str, str] = {}
        for index, name in enumerate(lowered):
            if not name or index >= len(raw_row):
                continue
            row[name] = str(raw_row[index]) if raw_row[index] is not None else ""
        rowid = _coerce_rowid(row.get("rowid"))
        if rowid is None:
            continue
        row["rowid"] = str(rowid)
        highest = max(highest, rowid)
        rows.append(row)
    return rows, highest


def _coerce_rowid(value: Any) -> int | None:
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


def _user_map(users: Iterable[dict[str, Any]]) -> dict[str, str]:
    mapping: dict[str, str] = {}
    for user in users or []:
        if not isinstance(user, dict):
            continue
        name = str(user.get("Name") or user.get("Username") or "").strip()
        user_id = normalize_item_id(user.get("Id"))
        if not name or not user_id:
            continue
        mapping[user_id.replace("-", "")] = name
    return mapping


def _row_to_session(
    row: dict[str, str],
    *,
    users: dict[str, str],
    tz: ZoneInfo,
) -> tuple[PlaybackSession | None, str]:
    """Turn one plugin row into a clean session, or return a skip reason."""
    started_at = _parse_plugin_timestamp(row.get("datecreated"), tz)
    if started_at is None:
        return None, "invalid_date"
    user_key = str(row.get("userid") or "").strip().casefold().replace("-", "")
    username = users.get(user_key, "")
    if not username:
        return None, "unknown_user"
    duration_raw = str(row.get("playduration") or "").strip()
    try:
        duration_seconds = int(float(duration_raw)) if duration_raw else 0
    except (TypeError, ValueError):
        duration_seconds = 0
    is_invalid = duration_seconds <= 0
    item_type = str(row.get("itemtype") or "").strip()
    session = PlaybackSession(
        source=PLUGIN_SOURCE,
        source_key=f"pr:{row['rowid']}",
        username=username,
        item_id=normalize_item_id(row.get("itemid")),
        item_type=item_type,
        kind=classify_item_type(item_type),
        title=str(row.get("itemname") or "").strip()[:255],
        started_at=started_at,
        duration_seconds=max(0, duration_seconds),
        device=str(row.get("devicename") or "").strip()[:255],
        client=str(row.get("clientname") or "").strip()[:255],
        playback_method=str(row.get("playbackmethod") or "").strip()[:64],
        is_invalid=is_invalid,
        is_tiny=(not is_invalid) and duration_seconds < TINY_SESSION_SECONDS,
    )
    return session, ""


async def _import_playback_reporting(
    service: Any,
    *,
    settings: Any,
    tz: ZoneInfo,
    users: dict[str, str],
) -> dict[str, int]:
    client = service._jellyfin_client()
    with service.session_scope() as session:
        cursor = _coerce_rowid(_read_state(session, PLUGIN_CURSOR_KEY)) or 0

    counts = {
        "rows_seen": 0,
        "imported": 0,
        "duplicates": 0,
        "invalid_date": 0,
        "unknown_user": 0,
    }
    fetched = 0
    exhausted = False
    while fetched < MAX_PLUGIN_ROWS_PER_RUN:
        query = build_plugin_query(cursor)
        try:
            payload = await _playback_reporting_query_with_retry(client, query)
        except PluginBusy:
            raise
        except ClientConfigError as exc:
            raise PluginUnavailable(str(exc)) from exc
        except ExternalServiceError as exc:
            text = str(exc)
            if any(marker in text for marker in ("HTTP 404", "HTTP 401", "HTTP 403", "HTTP 400")):
                raise PluginUnavailable(f"The Playback Reporting plugin is not reachable ({text[:160]}).") from exc
            raise
        if not isinstance(payload, dict):
            raise PluginUnavailable("The Playback Reporting plugin returned an unexpected response.")
        rows, highest_rowid = _plugin_payload_rows(payload, cursor)
        if not rows:
            exhausted = True
            break
        fetched += len(rows)
        counts["rows_seen"] += len(rows)

        with service.session_scope() as session:
            existing = set(
                session.scalars(
                    select(PlaybackSession.source_key).where(
                        PlaybackSession.source == PLUGIN_SOURCE,
                        PlaybackSession.source_key.in_([f"pr:{row['rowid']}" for row in rows]),
                    )
                )
            )
            touched_users: set[str] = set()
            for row in rows:
                source_key = f"pr:{row['rowid']}"
                if source_key in existing:
                    counts["duplicates"] += 1
                    continue
                record, reason = _row_to_session(row, users=users, tz=tz)
                if record is None:
                    counts[reason] = counts.get(reason, 0) + 1
                    continue
                session.add(record)
                touched_users.add(record.username)
                counts["imported"] += 1
            _write_state(session, PLUGIN_CURSOR_KEY, str(highest_rowid))
            _write_state(session, PLUGIN_STATUS_KEY, "available")
            _write_state(session, LAST_SOURCE_KEY, PLUGIN_SOURCE)
        cursor = highest_rowid
        if len(rows) < PLUGIN_PAGE_SIZE:
            exhausted = True
            break
    # When the per-run cap cut the pass short, rows remain for the next run: record that the
    # import still has catching up to do so the V-041 first fill keeps counting it as pending
    # (and the background runner keeps going by itself) until every session is imported.
    with service.session_scope() as session:
        _write_state(session, PLUGIN_IMPORT_KEY, "complete" if exhausted else "pending")
    return counts


def import_pending(service: Any) -> bool:
    """True while Playback Reporting sessions are still being imported.

    A missing import state counts as pending (fail closed): the first pass after install or
    upgrade has to confirm the import has caught up before the fill can complete.
    """
    with service.session_scope() as session:
        state = str(_read_state(session, PLUGIN_IMPORT_KEY) or "").strip().lower()
    return state != "complete"


# ---------------------------------------------------------------------------
# Recording sessions from Jellyfin's active sessions (no plugin installed)


def _session_started_seconds(play_state: dict[str, Any]) -> int:
    ticks = play_state.get("PositionTicks")
    if not isinstance(ticks, (int, float)) or ticks <= 0:
        return 0
    return int(ticks // TICKS_PER_SECOND)


async def _record_active_sessions(
    service: Any,
    *,
    now: datetime,
    users: dict[str, str],
) -> dict[str, int]:
    client = service._jellyfin_client()
    try:
        active = await client.get_active_sessions()
    except ClientConfigError as exc:
        raise PluginUnavailable(str(exc)) from exc

    counts = {"observed": 0, "started": 0, "updated": 0, "closed": 0}
    observed_ids: set[int] = set()
    with service.session_scope() as session:
        open_rows = {
            row.id: row
            for row in session.scalars(
                select(PlaybackSession).where(
                    PlaybackSession.source == OWN_SOURCE,
                    PlaybackSession.is_open.is_(True),
                )
            )
        }
        open_by_key: dict[str, PlaybackSession] = {}
        for row in open_rows.values():
            # open rows carry "own:<session>:<item>@<sitting>" in source_key; the part before
            # the "@" identifies the stream we are still seeing.
            open_by_key.setdefault(row.source_key.rsplit("@", 1)[0], row)

        for entry in active:
            if not isinstance(entry, dict):
                continue
            playing = entry.get("NowPlayingItem")
            if not isinstance(playing, dict):
                continue
            item_id = normalize_item_id(playing.get("Id"))
            if not item_id:
                continue
            username = str(entry.get("UserName") or "").strip()
            if not username:
                username = users.get(normalize_item_id(entry.get("UserId")).replace("-", ""), "")
            if not username:
                continue
            play_state = entry.get("PlayState") if isinstance(entry.get("PlayState"), dict) else {}
            position_seconds = _session_started_seconds(play_state)
            stream_key = f"own:{normalize_item_id(entry.get('Id')) or 'session'}:{item_id}"
            counts["observed"] += 1

            existing = open_by_key.get(stream_key)
            if existing is not None:
                delta = position_seconds - int(existing.last_position_seconds or 0)
                if delta > 0:
                    existing.duration_seconds = int(existing.duration_seconds or 0) + delta
                existing.last_position_seconds = position_seconds
                existing.is_tiny = existing.duration_seconds < TINY_SESSION_SECONDS
                existing.is_invalid = existing.duration_seconds <= 0
                existing.updated_at = now
                observed_ids.add(existing.id)
                counts["updated"] += 1
                continue

            item_type = str(playing.get("Type") or "").strip()
            runtime_ticks = playing.get("RunTimeTicks")
            runtime_seconds = (
                int(runtime_ticks // TICKS_PER_SECOND)
                if isinstance(runtime_ticks, (int, float)) and runtime_ticks > 0
                else None
            )
            record = PlaybackSession(
                source=OWN_SOURCE,
                source_key=f"{stream_key}@{now.replace(microsecond=0).isoformat()}",
                username=username,
                item_id=item_id,
                item_type=item_type,
                kind=classify_item_type(item_type),
                title=str(playing.get("Name") or "").strip()[:255],
                series_id=normalize_item_id(playing.get("SeriesId")),
                series_name=str(playing.get("SeriesName") or "").strip()[:255],
                started_at=now - timedelta(seconds=position_seconds),
                duration_seconds=position_seconds,
                device=str(entry.get("DeviceName") or "").strip()[:255],
                client=str(entry.get("Client") or "").strip()[:255],
                runtime_seconds=runtime_seconds,
                is_tiny=position_seconds < TINY_SESSION_SECONDS,
                is_invalid=position_seconds <= 0,
                is_open=True,
                last_position_seconds=position_seconds,
            )
            session.add(record)
            session.flush()
            observed_ids.add(record.id)
            open_by_key[stream_key] = record
            counts["started"] += 1

        for row_id, row in open_rows.items():
            if row_id in observed_ids:
                continue
            row.is_open = False
            row.is_tiny = row.duration_seconds < TINY_SESSION_SECONDS
            row.is_invalid = row.duration_seconds <= 0
            counts["closed"] += 1

        _write_state(session, LAST_SOURCE_KEY, OWN_SOURCE)
    return counts


# ---------------------------------------------------------------------------
# Metadata lookups (runtime, series) and autoplay marking


async def _resolve_item_metadata(
    service: Any,
    *,
    limit: int | None = None,
    sleep: Any = None,
) -> int:
    """Fill runtime/series on sessions from Jellyfin item details; 0 runtime means 'not found'.

    The first fill runs to completion in one paced background pass (no per-run cap unless a
    caller passes limit); each batch is committed before the next request, so an interrupted run
    resumes where it stopped.
    """
    pause_sleep = sleep or asyncio.sleep
    client = service._jellyfin_client()
    with service.session_scope() as session:
        rows = session.execute(
            select(PlaybackSession.item_id)
            .where(
                PlaybackSession.runtime_seconds.is_(None),
                PlaybackSession.item_id != "",
                PlaybackSession.kind.in_(("movie", "episode")),
            )
            .distinct()
        )
        item_ids: list[str] = []
        seen: set[str] = set()
        for (raw_item_id,) in rows:
            item_id = str(raw_item_id or "").strip()
            if not item_id or item_id in seen:
                continue
            seen.add(item_id)
            item_ids.append(item_id)
            if limit is not None and len(item_ids) >= max(1, int(limit)):
                break
    if not item_ids:
        return 0

    updated = 0
    batches = range(0, len(item_ids), MAX_ITEM_LOOKUP_BATCH)
    for start in batches:
        batch = item_ids[start : start + MAX_ITEM_LOOKUP_BATCH]
        try:
            items = await client.get_items_by_ids(batch)
        except (ClientConfigError, ExternalServiceError) as exc:
            logger.info("Viewing record could not read item details yet: %s", exc)
            break
        details: dict[str, dict[str, Any]] = {}
        for item in items if isinstance(items, list) else []:
            if isinstance(item, dict):
                details[normalize_item_id(item.get("Id"))] = item
        with service.session_scope() as session:
            rows = list(
                session.scalars(
                    select(PlaybackSession).where(
                        PlaybackSession.runtime_seconds.is_(None),
                        PlaybackSession.item_id.in_(batch),
                    )
                )
            )
            for row in rows:
                item = details.get(row.item_id)
                if item is None:
                    # Jellyfin no longer returns this item (deleted or gone): mark it not-found
                    # with the existing 0 runtime marker in this same transaction, so the
                    # details backlog reaches zero and the V-041 fill can complete. Without
                    # this, a single vanished item would hold the first-fill gate forever.
                    row.runtime_seconds = 0
                    updated += 1
                    continue
                ticks = item.get("RunTimeTicks")
                if isinstance(ticks, (int, float)) and ticks > 0:
                    row.runtime_seconds = int(ticks // TICKS_PER_SECOND)
                else:
                    row.runtime_seconds = 0
                series_id = normalize_item_id(item.get("SeriesId"))
                if series_id and not row.series_id:
                    row.series_id = series_id
                series_name = str(item.get("SeriesName") or "").strip()
                if series_name and not row.series_name:
                    row.series_name = series_name[:255]
                updated += 1
        if start + MAX_ITEM_LOOKUP_BATCH < len(item_ids):
            await pause_sleep(LOOKUP_PAUSE_SECONDS)
    return updated


def count_pending_item_details(service: Any) -> int:
    """Sessions that still lack Jellyfin item details (runtime/series) and would be looked up."""
    from sqlalchemy import func

    with service.session_scope() as session:
        return int(
            session.scalar(
                select(func.count(PlaybackSession.id)).where(
                    PlaybackSession.runtime_seconds.is_(None),
                    PlaybackSession.item_id != "",
                    PlaybackSession.kind.in_(("movie", "episode")),
                )
            )
            or 0
        )


def _mark_autoplay(service: Any) -> int:
    """Flag episodes that start right after the previous episode of the same series ended."""
    marked = 0
    with service.session_scope() as session:
        episode_rows = list(
            session.scalars(
                select(PlaybackSession)
                .where(
                    PlaybackSession.kind == "episode",
                    PlaybackSession.is_invalid.is_(False),
                    PlaybackSession.series_id != "",
                )
                .order_by(PlaybackSession.username.asc(), PlaybackSession.started_at.asc(), PlaybackSession.id.asc())
            )
        )
        previous: dict[tuple[str, str], PlaybackSession] = {}
        for row in episode_rows:
            key = (row.username, row.series_id)
            prev = previous.get(key)
            previous[key] = row
            if prev is None:
                continue
            prev_end = prev.started_at + timedelta(seconds=max(0, int(prev.duration_seconds or 0)))
            gap = (row.started_at - prev_end).total_seconds()
            if -30 <= gap <= AUTOPLAY_GAP_SECONDS:
                if not row.is_autoplay:
                    row.is_autoplay = True
                    marked += 1
            elif row.is_autoplay:
                row.is_autoplay = False
    return marked


def _sessions_finished_since(service: Any, *, run_started_at: datetime) -> int:
    """Sessions stored during this sync that reached at least 90% of the title runtime."""
    finished = 0
    with service.session_scope() as session:
        rows = session.scalars(
            select(PlaybackSession).where(
                PlaybackSession.created_at >= run_started_at,
                PlaybackSession.kind.in_(("movie", "episode")),
                PlaybackSession.is_invalid.is_(False),
                PlaybackSession.is_tiny.is_(False),
                PlaybackSession.runtime_seconds.is_not(None),
                PlaybackSession.runtime_seconds > 0,
            )
        )
        for row in rows:
            if row.runtime_seconds and row.duration_seconds >= FINISHED_SHARE * row.runtime_seconds:
                finished += 1
    return finished


# ---------------------------------------------------------------------------
# Retention purge


def _purge_expired(service: Any, *, now: datetime, retention_days: int) -> dict[str, int]:
    if retention_days <= 0:
        return {"sessions": 0, "impressions": 0}
    cutoff = now - timedelta(days=retention_days)
    with service.session_scope() as session:
        sessions_deleted = session.execute(
            delete(PlaybackSession).where(PlaybackSession.started_at < cutoff)
        ).rowcount or 0
        impressions_deleted = session.execute(
            delete(ListImpression).where(ListImpression.last_shown_at < cutoff)
        ).rowcount or 0
    return {"sessions": int(sessions_deleted), "impressions": int(impressions_deleted)}


# ---------------------------------------------------------------------------
# What the lists showed (part 6 recording)


def record_list_impressions(
    service: Any,
    username: str,
    list_key: str,
    entries: Iterable[dict[str, Any]],
    *,
    shown_at: datetime | None = None,
    scoring_version: str = "",
) -> int:
    """Record that a list snapshot showed these titles to this person (first/last shown, ranks)."""
    cleaned_username = str(username or "").strip()
    cleaned_list_key = str(list_key or "").strip()
    if not cleaned_username or not cleaned_list_key:
        return 0
    shown = shown_at or datetime.utcnow()
    version = str(scoring_version or "").strip()[:32]
    prepared: list[dict[str, Any]] = []
    for entry in entries or []:
        if not isinstance(entry, dict):
            continue
        media_type = _normalize_media_type(entry.get("media_type"))
        title = str(entry.get("title") or "").strip()
        if not media_type or not title:
            continue
        tmdb_id = _coerce_int(entry.get("tmdb_id") or entry.get("tmdb"))
        imdb_id = str(entry.get("imdb_id") or "").strip()[:32]
        rank = _coerce_int(entry.get("rank")) or 0
        prepared.append(
            {
                "media_type": media_type,
                "title": title[:255],
                "tmdb_id": tmdb_id,
                "imdb_id": imdb_id,
                "rank": rank,
                "title_key": impression_title_key(media_type=media_type, title=title, tmdb_id=tmdb_id),
            }
        )
    if not prepared:
        return 0

    touched = 0
    with service.session_scope() as session:
        existing = {
            row.title_key: row
            for row in session.scalars(
                select(ListImpression).where(
                    ListImpression.username == cleaned_username,
                    ListImpression.list_key == cleaned_list_key,
                )
            )
        }
        for entry in prepared:
            row = existing.get(entry["title_key"])
            if row is None:
                row = ListImpression(
                    username=cleaned_username,
                    list_key=cleaned_list_key,
                    media_type=entry["media_type"],
                    title_key=entry["title_key"],
                    title=entry["title"],
                    tmdb_id=entry["tmdb_id"],
                    imdb_id=entry["imdb_id"],
                    first_shown_at=shown,
                    last_shown_at=shown,
                    scoring_version=version,
                    times_shown=1,
                    last_rank=entry["rank"],
                    best_rank=entry["rank"],
                )
                session.add(row)
                existing[entry["title_key"]] = row
            else:
                row.last_shown_at = shown
                row.times_shown = int(row.times_shown or 0) + 1
                if entry["rank"] > 0:
                    row.last_rank = entry["rank"]
                    current_best = int(row.best_rank or 0)
                    row.best_rank = entry["rank"] if current_best <= 0 else min(current_best, entry["rank"])
                if entry["tmdb_id"] and not row.tmdb_id:
                    row.tmdb_id = entry["tmdb_id"]
                if entry["imdb_id"] and not row.imdb_id:
                    row.imdb_id = entry["imdb_id"]
                row.title = entry["title"]
            if version:
                row.scoring_version = version
            touched += 1
    return touched


def record_suggested_impressions(
    service: Any,
    username: str,
    candidates: Sequence[dict[str, Any]],
    *,
    scoring_version: str = "",
) -> int:
    """Record a Suggested For You snapshot as shown lists, split into movies and shows."""
    by_list: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for candidate in candidates or []:
        if not isinstance(candidate, dict):
            continue
        media_type = _normalize_media_type(candidate.get("media_type"))
        list_key = SUGGESTED_LIST_KEY_BY_MEDIA.get(media_type)
        if list_key is None:
            continue
        external_ids = candidate.get("external_ids") if isinstance(candidate.get("external_ids"), dict) else {}
        entries = by_list[list_key]
        entries.append(
            {
                "media_type": media_type,
                "title": str(candidate.get("title") or "").strip(),
                "tmdb_id": external_ids.get("tmdb") or candidate.get("tmdb_id"),
                "imdb_id": str(external_ids.get("imdb") or "").strip(),
                "rank": len(entries) + 1,
            }
        )
    total = 0
    for list_key, entries in by_list.items():
        total += record_list_impressions(
            service, username, list_key, entries, scoring_version=scoring_version
        )
    return total


def record_stremio_impressions(
    service: Any,
    username: str,
    rows: Sequence[Any],
    *,
    scoring_version: str = "",
) -> int:
    """Record a Stremio catalog snapshot as shown lists, split into movies and shows."""
    by_list: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows or []:
        media_type = _normalize_media_type(getattr(row, "media_type", ""))
        stremio_type = str(getattr(row, "stremio_type", "") or "").strip().casefold()
        if stremio_type == "series":
            media_type = "tv"
        list_key = STREMIO_LIST_KEY_BY_MEDIA.get(media_type)
        if list_key is None:
            continue
        entries = by_list[list_key]
        entries.append(
            {
                "media_type": media_type,
                "title": str(getattr(row, "title", "") or "").strip(),
                "tmdb_id": getattr(row, "tmdb_id", None),
                "imdb_id": str(getattr(row, "imdb_id", "") or "").strip(),
                "rank": int(getattr(row, "rank", 0) or 0) or (len(entries) + 1),
            }
        )
    total = 0
    for list_key, entries in by_list.items():
        total += record_list_impressions(
            service, username, list_key, entries, scoring_version=scoring_version
        )
    return total


def _library_tmdb_map(session: Session) -> dict[str, int]:
    """Jellyfin item/series id -> TMDb id, from the library index."""
    mapping: dict[str, int] = {}
    rows = session.execute(
        select(LibraryMedia.media_server_id, LibraryMedia.tmdb_id).where(LibraryMedia.tmdb_id.is_not(None))
    )
    for item_id, tmdb_id in rows:
        key = normalize_item_id(item_id)
        if key and tmdb_id:
            mapping[key] = int(tmdb_id)
    return mapping


def _session_impression_keys(
    row: PlaybackSession,
    tmdb_by_item: dict[str, int],
) -> set[str]:
    keys: set[str] = set()
    if row.kind == "movie":
        media_type, title = "movie", row.title
        lookup_id = row.item_id
    elif row.kind == "episode":
        media_type, title = "tv", row.series_name or row.title
        lookup_id = row.series_id or row.item_id
    else:
        return keys
    tmdb_id = tmdb_by_item.get(normalize_item_id(lookup_id))
    if tmdb_id:
        keys.add(impression_title_key(media_type=media_type, title=title, tmdb_id=tmdb_id))
    if title:
        keys.add(impression_title_key(media_type=media_type, title=title))
    return keys


def refresh_impression_plays(
    service: Any,
    *,
    now: datetime | None = None,
    limit: int = MAX_IMPRESSION_CHECKS_PER_RUN,
) -> int:
    """Link a later play to the list impression that showed the title (once per impression)."""
    current = now or datetime.utcnow()
    window_start = current - timedelta(days=IMPRESSION_PLAY_WINDOW_DAYS)
    linked = 0
    with service.session_scope() as session:
        impressions = list(
            session.scalars(
                select(ListImpression)
                .where(
                    ListImpression.played_at.is_(None),
                    ListImpression.first_shown_at >= window_start,
                    ListImpression.first_shown_at <= current,
                )
                .order_by(ListImpression.first_shown_at.desc())
                .limit(limit)
            )
        )
        if not impressions:
            return 0
        usernames = sorted({row.username for row in impressions})
        sessions = list(
            session.scalars(
                select(PlaybackSession)
                .where(
                    PlaybackSession.username.in_(usernames),
                    PlaybackSession.kind.in_(("movie", "episode")),
                    PlaybackSession.is_invalid.is_(False),
                    PlaybackSession.started_at >= window_start,
                    PlaybackSession.started_at <= current,
                )
                .order_by(PlaybackSession.started_at.asc(), PlaybackSession.id.asc())
            )
        )
        tmdb_by_item = _library_tmdb_map(session)
        sessions_by_user: dict[str, list[tuple[PlaybackSession, set[str]]]] = defaultdict(list)
        for row in sessions:
            sessions_by_user[row.username].append((row, _session_impression_keys(row, tmdb_by_item)))

        for impression in impressions:
            earliest: PlaybackSession | None = None
            for row, keys in sessions_by_user.get(impression.username, []):
                if row.started_at < impression.first_shown_at:
                    continue
                if impression.title_key not in keys:
                    continue
                earliest = row
                break
            if earliest is None:
                continue
            impression.played_at = earliest.started_at
            impression.played_session_pk = earliest.id
            linked += 1
    return linked


# ---------------------------------------------------------------------------
# Aggregates


@dataclass(slots=True)
class _TitleGroup:
    username: str
    media_type: str
    title: str
    item_id: str
    series_id: str
    sessions: list[PlaybackSession]


def _group_title_key(row: PlaybackSession) -> str:
    if row.kind == "movie":
        return f"movie:{row.item_id or title_slug(row.title)}"
    return f"tv:{row.series_id or title_slug(row.series_name or row.title)}"


def _finish_share(row: PlaybackSession) -> float | None:
    runtime = row.runtime_seconds
    if not runtime or runtime <= 0 or row.duration_seconds <= 0:
        return None
    return min(1.0, row.duration_seconds / float(runtime))


def _session_end(row: PlaybackSession) -> datetime:
    return row.started_at + timedelta(seconds=max(0, int(row.duration_seconds or 0)))


def _habit_stats(sessions: Sequence[PlaybackSession], tz: ZoneInfo) -> dict[str, Any]:
    hour_counts: Counter[int] = Counter()
    weekday_seconds = 0
    weekend_seconds = 0
    device_seconds: Counter[str] = Counter()
    for row in sessions:
        seconds = max(0, int(row.duration_seconds or 0))
        local_start = _local_from_utc(row.started_at, tz)
        hour_counts[local_start.hour] += 1
        if local_start.weekday() >= 5:
            weekend_seconds += seconds
        else:
            weekday_seconds += seconds
        device = row.device or "unknown"
        device_seconds[device] += seconds
    total_seconds = weekday_seconds + weekend_seconds
    usual = [hour for hour, _count in sorted(hour_counts.items(), key=lambda item: (-item[1], item[0]))[:3]]
    devices = [
        {"device": device, "minutes": round(seconds / 60.0, 1)}
        for device, seconds in sorted(device_seconds.items(), key=lambda item: (-item[1], item[0]))
        if seconds >= 0
    ]
    return {
        "usual_hours": usual,
        "hour_histogram": {str(hour): count for hour, count in sorted(hour_counts.items())},
        "weekday_minutes": round(weekday_seconds / 60.0, 1),
        "weekend_minutes": round(weekend_seconds / 60.0, 1),
        "weekend_share": round(weekend_seconds / float(total_seconds), 3) if total_seconds > 0 else None,
        "devices": devices,
    }


def _title_stats(
    group: _TitleGroup,
    *,
    now: datetime,
    tz: ZoneInfo,
) -> dict[str, Any]:
    rows = sorted(group.sessions, key=lambda row: (row.started_at, row.id or 0))
    counted = [row for row in rows if not row.is_tiny and not row.is_invalid and row.duration_seconds > 0]
    seconds = sum(row.duration_seconds for row in counted)
    item_share_lists: dict[str, list[float]] = defaultdict(list)
    for row in counted:
        share = _finish_share(row)
        if share is None:
            continue
        item_key = str(row.item_id or row.title or f"row:{row.id or 0}")
        item_share_lists[item_key].append(share)
    item_totals = {
        key: total
        for key, values in item_share_lists.items()
        if (total := v041_share_sum(values)) is not None
    }
    finished_items = {
        key
        for key, total in item_totals.items()
        if total >= FINISHED_SHARE
    }
    finished_rows = [
        row
        for row in counted
        if str(row.item_id or row.title or f"row:{row.id or 0}") in finished_items
        and _finish_share(row) is not None
    ]
    if group.media_type == "movie":
        raw_total = sum(share for values in item_share_lists.values() for share in values)
        completed_watches = int(raw_total // FINISHED_SHARE) if item_share_lists else 0
        rewatches = max(0, completed_watches - 1)
    else:
        completed_episodes = {
            key: int(sum(values) // FINISHED_SHARE)
            for key, values in item_share_lists.items()
            if sum(values) >= FINISHED_SHARE
        }
        rewatches = sum(count - 1 for count in completed_episodes.values() if count > 1)

    status = "unknown"
    if finished_items:
        status = "finished"
    elif counted:
        last_share = _finish_share(counted[-1])
        if last_share is not None and last_share >= PAUSED_SHARE:
            idle_days = (now - _session_end(counted[-1])).total_seconds() / 86400.0
            status = "paused" if idle_days <= DROPPED_AFTER_DAYS else "dropped"

    episodes_per_sitting: float | None = None
    sittings: list[list[PlaybackSession]] = []
    if group.media_type == "tv":
        for row in counted:
            if sittings and (row.started_at - _session_end(sittings[-1][-1])).total_seconds() <= SITTING_GAP_SECONDS:
                sittings[-1].append(row)
            else:
                sittings.append([row])
        if sittings:
            episodes_per_sitting = round(len(counted) / float(len(sittings)), 2)

    habits = _habit_stats(counted, tz)
    return {
        "title": group.title,
        "media_type": group.media_type,
        "item_id": group.item_id or None,
        "series_id": group.series_id or None,
        "first_watched": rows[0].started_at.isoformat() if rows else None,
        "last_watched": rows[-1].started_at.isoformat() if rows else None,
        "minutes": round(seconds / 60.0, 1),
        "sessions": len(counted),
        "tiny_sessions": sum(1 for row in rows if row.is_tiny),
        "autoplay_sessions": sum(1 for row in counted if row.is_autoplay),
        "share_finished": round(max(item_totals.values()), 3) if item_totals else None,
        "finished_sessions": len(finished_rows),
        "rewatches": rewatches,
        "status": status,
        "episodes_per_sitting": episodes_per_sitting,
        "sittings": len(sittings) if group.media_type == "tv" else None,
        **habits,
    }


def build_viewing_record(
    service: Any,
    username: str | None = None,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Per-title and per-person viewing stats from the locally kept sessions."""
    current = now or datetime.utcnow()
    settings = _settings_of(service)
    tz = _timezone_of(settings)
    with service.session_scope() as session:
        stmt = select(PlaybackSession).where(
            PlaybackSession.kind.in_(("movie", "episode")),
            PlaybackSession.is_invalid.is_(False),
        )
        if username:
            stmt = stmt.where(PlaybackSession.username == str(username))
        rows = list(session.scalars(stmt.order_by(PlaybackSession.started_at.asc(), PlaybackSession.id.asc())))

    grouped: dict[tuple[str, str], list[PlaybackSession]] = defaultdict(list)
    for row in rows:
        grouped[(row.username, _group_title_key(row))].append(row)

    people: dict[str, dict[str, Any]] = {}
    for (person, _key), sessions in grouped.items():
        first = sessions[0]
        media_type = "tv" if first.kind == "episode" else "movie"
        title = (first.series_name or first.title) if media_type == "tv" else first.title
        group = _TitleGroup(
            username=person,
            media_type=media_type,
            title=title,
            item_id="" if media_type == "tv" else first.item_id,
            series_id=first.series_id if media_type == "tv" else "",
            sessions=sessions,
        )
        people.setdefault(person, {"username": person, "titles": [], "summary": {}})
        people[person]["titles"].append(_title_stats(group, now=current, tz=tz))

    for person, payload in people.items():
        titles = sorted(payload["titles"], key=lambda item: (item["last_watched"] or "", item["title"]), reverse=True)
        payload["titles"] = titles
        person_rows = [row for row in rows if row.username == person]
        counted = [row for row in person_rows if not row.is_tiny and row.duration_seconds > 0]
        habits = _habit_stats(counted, tz)
        statuses = Counter(item["status"] for item in titles)
        payload["summary"] = {
            "titles": len(titles),
            "minutes": round(sum(row.duration_seconds for row in counted) / 60.0, 1),
            "sessions": len(counted),
            "finished_titles": statuses.get("finished", 0),
            "paused_titles": statuses.get("paused", 0),
            "dropped_titles": statuses.get("dropped", 0),
            "rewatches": sum(item["rewatches"] for item in titles),
            **habits,
        }

    return {
        "generated_at": current.isoformat(),
        "timezone": str(tz.key),
        "people": people,
    }


# ---------------------------------------------------------------------------
# Snapshot for the settings page and the API


def build_snapshot(service: Any) -> dict[str, Any]:
    settings = _settings_of(service)
    with service.session_scope() as session:
        sessions = list(session.scalars(select(PlaybackSession)))
        impressions_total = int(session.scalar(select(func.count(ListImpression.id))) or 0)
        impressions_played = int(
            session.scalar(
                select(func.count(ListImpression.id)).where(ListImpression.played_at.is_not(None))
            )
            or 0
        )
        plugin_status = _read_state(session, PLUGIN_STATUS_KEY)
        last_source = _read_state(session, LAST_SOURCE_KEY)

    started = [row.started_at for row in sessions if row.started_at]
    task = service.get_task_snapshot(ENGINE)
    return {
        "enabled": bool(getattr(settings, "viewing_record_enabled", False)),
        "retention_days": int(getattr(settings, "viewing_record_retention_days", 0) or 0),
        "sessions_total": len(sessions),
        "sessions_movies": sum(1 for row in sessions if row.kind == "movie"),
        "sessions_episodes": sum(1 for row in sessions if row.kind == "episode"),
        "sessions_live_tv": sum(1 for row in sessions if row.kind == "live_tv"),
        "sessions_tiny": sum(1 for row in sessions if row.is_tiny),
        "sessions_autoplay": sum(1 for row in sessions if row.is_autoplay),
        "sessions_invalid": sum(1 for row in sessions if row.is_invalid),
        "sessions_open": sum(1 for row in sessions if row.is_open),
        "oldest_session_at": min(started).isoformat() if started else None,
        "newest_session_at": max(started).isoformat() if started else None,
        "impressions_total": impressions_total,
        "impressions_played": impressions_played,
        "plugin_status": plugin_status,
        "last_source": last_source,
        "task": task,
    }


# ---------------------------------------------------------------------------
# The background job


async def run_viewing_record(
    service: Any,
    *,
    trigger_source: str = "manual",
    now: datetime | None = None,
) -> dict[str, Any]:
    """One viewing-record sync: import or record sessions, clean, link plays, purge, report."""
    settings = _settings_of(service)
    if not bool(getattr(settings, "viewing_record_enabled", False)):
        summary = "Viewing Record is off; nothing was read or recorded."
        logger.info("Viewing Record skipped: %s", summary)
        return {"status": "disabled", "summary": summary}
    if str(getattr(settings, "normalized_media_server_provider", "jellyfin")) != "jellyfin":
        summary = "Viewing Record needs Jellyfin as the active media server."
        logger.info("Viewing Record skipped: %s", summary)
        return {"status": "skipped", "summary": summary}
    if not getattr(settings, "jellyfin_base_url", None) or not getattr(settings, "jellyfin_api_key", None):
        summary = "Viewing Record skipped: Jellyfin is not configured."
        logger.info("Viewing Record skipped: %s", summary)
        return {"status": "skipped", "summary": summary}

    current = now or datetime.utcnow()
    started_wall = datetime.utcnow()
    tz = _timezone_of(settings)
    with service.session_scope() as session:
        task = service._start_task(session, ENGINE)
    task_id = task.id

    summary = ""
    status = "success"
    detail: dict[str, Any] = {"trigger": trigger_source}
    try:
        client = service._jellyfin_client()
        try:
            users = _user_map(await client.list_users())
        except (ClientConfigError, ExternalServiceError) as exc:
            summary = f"Viewing Record paused: Jellyfin users could not be read ({str(exc)[:200]})."
            logger.info("Viewing Record paused: %s", exc)
            service._update_task(
                task_id,
                status="paused",
                summary=summary,
                current_label="",
                detail_payload=detail,
                finished=True,
            )
            return {"status": "paused", "summary": summary, "detail": detail}

        source_used = ""
        imported: dict[str, int] = {}
        recorded: dict[str, int] = {}
        try:
            imported = await _import_playback_reporting(service, settings=settings, tz=tz, users=users)
            source_used = PLUGIN_SOURCE
        except PluginBusy as exc:
            # One busy answer was retried and the plugin is still locked: skip this run
            # quietly (never a failed task) and let the next scheduled run try again.
            summary = (
                "Playback Reporting is busy (database is locked); this run was skipped quietly "
                "until the next scheduled run."
            )
            logger.info("Viewing Record skipped this run quietly: %s", exc)
            detail["busy_skipped"] = True
            detail["source"] = PLUGIN_SOURCE
            service._update_task(
                task_id,
                status="success",
                summary=summary,
                current_label="",
                detail_payload=detail,
                finished=True,
            )
            return {"status": "success", "summary": summary, "detail": detail}
        except PluginUnavailable as exc:
            logger.info("Viewing Record falls back to active sessions: %s", exc)
            with service.session_scope() as session:
                _write_state(session, PLUGIN_STATUS_KEY, f"unavailable: {str(exc)[:160]}")
                # No Playback Reporting import to catch up on in fallback mode.
                _write_state(session, PLUGIN_IMPORT_KEY, "complete")
            recorded = await _record_active_sessions(service, now=current, users=users)
            source_used = OWN_SOURCE

        resolved = await _resolve_item_metadata(service)
        autoplay = _mark_autoplay(service)
        linked = refresh_impression_plays(service, now=current)
        purged = _purge_expired(
            service,
            now=current,
            retention_days=int(getattr(settings, "viewing_record_retention_days", 0) or 0),
        )
        finished_sessions = _sessions_finished_since(service, run_started_at=started_wall)
        if finished_sessions:
            # Someone finished something: refresh the V-041 lists now (fast, no model calls).
            detail["finished_sessions"] = finished_sessions
            try:
                from app.core import v041_lists

                refresh = await v041_lists.refresh_lists_for(service, trigger="after_finish")
                detail["list_refresh"] = {
                    "status": refresh.get("status"),
                    "summary": refresh.get("summary"),
                }
            except Exception:  # noqa: BLE001 - a list refresh must never fail the viewing sync
                logger.exception("V-041 list refresh after a finished session failed")

        still_importing = source_used == PLUGIN_SOURCE and import_pending(service)
        detail.update(
            {
                "source": source_used,
                "plugin": imported,
                "sessions": recorded,
                "metadata_resolved": resolved,
                "autoplay_marked": autoplay,
                "impressions_linked": linked,
                "purged": purged,
                "import_pending": still_importing,
            }
        )
        if source_used == PLUGIN_SOURCE:
            summary = (
                f"Imported {imported.get('imported', 0)} Playback Reporting session(s) "
                f"({imported.get('rows_seen', 0)} row(s) seen, {imported.get('duplicates', 0)} duplicate(s), "
                f"{imported.get('unknown_user', 0)} unknown user(s), {imported.get('invalid_date', 0)} bad date(s)); "
                f"{resolved} item detail(s) resolved, {linked} play(s) linked, "
                f"{purged.get('sessions', 0)} row(s) purged."
            )
            if still_importing:
                summary += " More Playback Reporting rows remain: the import continues in the next pass."
        else:
            summary = (
                f"Playback Reporting plugin not usable; recorded {recorded.get('observed', 0)} active session(s) "
                f"({recorded.get('started', 0)} new, {recorded.get('updated', 0)} updated, {recorded.get('closed', 0)} closed); "
                f"{resolved} item detail(s) resolved, {linked} play(s) linked, "
                f"{purged.get('sessions', 0)} row(s) purged."
            )

        service._update_task(
            task_id,
            status="success",
            summary=summary,
            progress_current=1,
            progress_total=1,
            current_label=source_used,
            detail_payload=detail,
            finished=True,
        )
    except Exception as exc:  # noqa: BLE001 - the task row must record the failure
        summary = f"Viewing Record failed: {str(exc)[:300]}"
        logger.exception("Viewing Record failed")
        service._update_task(
            task_id,
            status="failed",
            summary=summary,
            current_label="",
            detail_payload=detail,
            finished=True,
        )
        raise
    return {"status": status, "summary": summary, "detail": detail}
