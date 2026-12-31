"""V-041 merged viewing record: Playback Reporting sessions plus Jellyfin played history.

Implements the Build side of `.fleet/briefs/V-041-interface.md`:

* section 3 - one merged record per user (`build_merged_viewing`)
* section 2/5 - the library access set per user and the recipe input assembler
  (`build_library_access`, `build_blocked_title_keys`, `build_recipe_input`)

Sessions come from V-040 part 1's `playback_sessions` table (raw rows stay there and keep their
retention window). Jellyfin's played history fills the plays that happened before the plugin
history began: a history row is kept only when no session for the same user and item id sits
within +/-24 hours of its LastPlayedDate.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.api.base import ClientConfigError, ExternalServiceError
from app.core.library_facts import collect_library_titles, load_tmdb_facts
from app.core.models import LibraryMedia, PlaybackSession
from app.core.v041_contract import (
    VIEWING_SCHEMA,
    v041_episode_key,
    v041_normalize_media_type,
    v041_parse_timestamp,
    v041_slug,
    v041_timestamp,
    v041_title_key,
)
from app.core.viewing_record import normalize_item_id

logger = logging.getLogger("vanguarr.v041")

DEDUPE_WINDOW_SECONDS = 24 * 3600
ACCESS_MAX_CONCURRENT_USERS = 3


def _settings_of(service: Any) -> Any:
    settings = service.settings
    if hasattr(settings, "snapshot"):
        return settings.snapshot()
    return settings


def _jellyfin_ready(settings: Any) -> bool:
    if str(getattr(settings, "normalized_media_server_provider", "jellyfin")) != "jellyfin":
        return False
    return bool(getattr(settings, "jellyfin_base_url", None) and getattr(settings, "jellyfin_api_key", None))


# ---------------------------------------------------------------------------
# Library index helpers


class _LibraryIndex:
    """Jellyfin item/series id -> (tmdb id, media type, title) from the library rows."""

    def __init__(self, rows: list[LibraryMedia]) -> None:
        self._by_item: dict[str, dict[str, Any]] = {}
        for row in rows:
            media_type = v041_normalize_media_type(row.media_type)
            if media_type not in {"movie", "tv"}:
                continue
            item_id = normalize_item_id(row.media_server_id)
            if not item_id:
                continue
            entry = {
                "tmdb_id": int(row.tmdb_id) if row.tmdb_id else None,
                "media_type": media_type,
                "title": str(row.title or ""),
                "available": str(row.state or "") == "available",
            }
            existing = self._by_item.get(item_id)
            if existing is None or (entry["available"] and not existing["available"]):
                self._by_item[item_id] = entry

    def title_key(self, media_type: str, item_id: Any, title: Any) -> str:
        lookup = self._by_item.get(normalize_item_id(item_id)) if item_id else None
        tmdb_id = lookup["tmdb_id"] if lookup is not None else None
        fallback_title = title
        if lookup is not None and not fallback_title:
            fallback_title = lookup["title"]
        return v041_title_key(media_type, tmdb_id, fallback_title)

    def title_key_for_item(self, item_id: Any) -> str | None:
        lookup = self._by_item.get(normalize_item_id(item_id))
        if lookup is None:
            return None
        return v041_title_key(lookup["media_type"], lookup["tmdb_id"], lookup["title"])

    def all_item_ids(self) -> list[str]:
        return sorted(self._by_item)

    def episode_title_key(self, series_id: Any, series_name: Any) -> str | None:
        """Show title key for an episode, or None when the show cannot be identified.

        An episode must never stand in as its own title: without a resolvable series (library
        row for the series id, or at least a series name) the episode is unresolved and produces
        no event at all.
        """
        lookup = self._by_item.get(normalize_item_id(series_id)) if series_id else None
        if lookup is not None:
            return v041_title_key("tv", lookup["tmdb_id"], lookup["title"] or series_name)
        cleaned = str(series_name or "").strip()
        if cleaned:
            return v041_title_key("tv", None, cleaned)
        return None


def _library_rows(session: Session) -> list[LibraryMedia]:
    return list(session.scalars(select(LibraryMedia)))


# ---------------------------------------------------------------------------
# Section 3: merged viewing record


def _session_event(row: PlaybackSession, library: _LibraryIndex) -> dict[str, Any] | None:
    is_episode = row.kind == "episode"
    media_type = "tv" if is_episode else "movie"
    if is_episode:
        title_key = library.episode_title_key(row.series_id, row.series_name)
        if title_key is None:
            # Unresolved episode (no series id in the library and no series name yet): never use
            # the episode as its own title; it is skipped and counted until item details arrive.
            return None
        episode_key = v041_episode_key(title_key, row.item_id)
    else:
        title_key = library.title_key("movie", row.item_id, row.title)
        episode_key = None
    duration = int(row.duration_seconds or 0)
    runtime = int(row.runtime_seconds) if row.runtime_seconds and int(row.runtime_seconds) > 0 else None
    finish_share = round(min(1.0, duration / float(runtime)), 3) if runtime and duration > 0 else None
    started_at = v041_timestamp(row.started_at)
    source = "playback_reporting" if row.source == "playback_reporting" else "active_session"
    return {
        "event_id": f"session:{row.source_key}",
        "media_type": media_type,
        "title_key": title_key,
        "episode_key": episode_key,
        "title": str(row.title or ""),
        "series_name": str(row.series_name or "") or None,
        "item_id": normalize_item_id(row.item_id) or None,
        "series_id": normalize_item_id(row.series_id) or None,
        "started_at": started_at,
        "ended_at": v041_timestamp(row.started_at + timedelta(seconds=duration)) if duration > 0 else None,
        "duration_seconds": duration,
        "runtime_seconds": runtime,
        "finish_share": finish_share,
        "source": source,
        "device": str(row.device or ""),
        "is_tiny": bool(row.is_tiny),
        "is_autoplay": bool(row.is_autoplay),
        "is_invalid": bool(row.is_invalid),
    }


def _history_item_event(
    username: str,
    item: dict[str, Any],
    library: _LibraryIndex,
) -> tuple[dict[str, Any] | None, datetime | None, str]:
    """Turn one played Jellyfin history row into a contract event (or None when unusable)."""
    item_type = str(item.get("Type") or "").strip()
    if item_type not in {"Movie", "Episode"}:
        return None, None, "type"
    user_data = item.get("UserData") if isinstance(item.get("UserData"), dict) else {}
    if not bool(user_data.get("Played")):
        return None, None, "unplayed"
    started = v041_parse_timestamp(user_data.get("LastPlayedDate"))
    try:
        play_count = int(user_data.get("PlayCount") or 0)
    except (TypeError, ValueError):
        play_count = 0
    if started is None:
        # Phantom plays: Jellyfin reports Gelato titles without loaded episodes as Played=true
        # with PlayCount=0 and LastPlayedDate=null (and there is no session). That is not a play,
        # so it must never create an event or mark the title as watched.
        if play_count <= 0:
            return None, None, "phantom"
        return None, None, "date"
    item_id = normalize_item_id(item.get("Id"))
    if not item_id:
        return None, None, "no_id"
    is_episode = item_type == "Episode"
    if is_episode:
        series_id = normalize_item_id(item.get("SeriesId"))
        series_name = str(item.get("SeriesName") or "").strip()
        title_key = library.episode_title_key(series_id, series_name)
        if title_key is None:
            return None, None, "unresolved"
        episode_key = v041_episode_key(title_key, item_id)
    else:
        series_id = ""
        series_name = ""
        title_key = library.title_key("movie", item_id, str(item.get("Name") or ""))
        episode_key = None
    ticks = item.get("RunTimeTicks")
    runtime = int(ticks // 10_000_000) if isinstance(ticks, (int, float)) and ticks > 0 else None
    started_text = v041_timestamp(started)
    return (
        {
            "event_id": f"history:{username}:{item_id}:{started_text}",
            "media_type": "tv" if is_episode else "movie",
            "title_key": title_key,
            "episode_key": episode_key,
            "title": str(item.get("Name") or "").strip(),
            "series_name": series_name or None,
            "item_id": item_id,
            "series_id": series_id or None,
            "started_at": started_text,
            "ended_at": None,
            "duration_seconds": None,
            "runtime_seconds": runtime,
            "finish_share": 1.0,
            "source": "jellyfin_history",
            "device": "",
            "is_tiny": False,
            "is_autoplay": False,
            "is_invalid": False,
        },
        started,
        "",
    )


def _title_aggregates(events: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    aggregates: dict[str, dict[str, Any]] = {}
    for event in events:
        if event.get("is_tiny") or event.get("is_autoplay") or event.get("is_invalid"):
            continue
        started = str(event.get("started_at") or "")
        key = str(event.get("title_key") or "")
        if not key or not started:
            continue
        entry = aggregates.get(key)
        if entry is None:
            aggregates[key] = {"first_real_start": started, "last_real_start": started, "event_count": 1}
            continue
        if started < entry["first_real_start"]:
            entry["first_real_start"] = started
        if started > entry["last_real_start"]:
            entry["last_real_start"] = started
        entry["event_count"] += 1
    return aggregates


async def build_merged_viewing(
    service: Any,
    *,
    usernames: list[str] | None = None,
    history_usernames: list[str] | None = None,
    now: datetime | None = None,
    include_history: bool = True,
    diagnostics: dict[str, Any] | None = None,
    client: Any = None,
) -> dict[str, Any]:
    """Contract section 3: merged per-user events (sessions + deduped Jellyfin played history).

    ``history_usernames`` limits which people's Jellyfin played history is read: local
    PlaybackSession rows for everyone are always loaded (so household signals stay complete),
    but a refresh for one person only asks Jellyfin about that person.
    """
    current = now or datetime.utcnow()
    settings = _settings_of(service)
    diag = diagnostics if diagnostics is not None else {}
    diag.setdefault("history_users", 0)
    diag.setdefault("history_items", 0)
    diag.setdefault("history_kept", 0)
    diag.setdefault("history_duplicates", 0)
    diag.setdefault("history_skipped", 0)
    diag.setdefault("history_phantom", 0)
    diag.setdefault("unresolved_episodes", 0)
    diag.setdefault("history_errors", [])

    with service.session_scope() as session:
        rows = list(
            session.scalars(
                select(PlaybackSession)
                .where(PlaybackSession.kind.in_(("movie", "episode")))
                .order_by(PlaybackSession.started_at.asc(), PlaybackSession.id.asc())
            )
        )
        library = _LibraryIndex(_library_rows(session))

    events_by_user: dict[str, list[dict[str, Any]]] = {}
    session_starts: dict[str, list[datetime]] = {}
    session_events: dict[str, list[tuple[datetime, dict[str, Any]]]] = {}
    for row in rows:
        person = str(row.username or "").strip()
        if not person:
            continue
        event = _session_event(row, library)
        if event is None:
            diag["unresolved_episodes"] += 1
            continue
        events_by_user.setdefault(person, []).append(event)
        if not row.is_invalid and row.started_at is not None:
            item_id = normalize_item_id(row.item_id)
            if item_id:
                key = f"{person}\n{item_id}"
                session_starts.setdefault(key, []).append(row.started_at)
                session_events.setdefault(key, []).append((row.started_at, event))

    if usernames:
        wanted = [str(name) for name in usernames]
    else:
        wanted = sorted(set(events_by_user) | {str(name) for name in diag.get("known_users", []) if name})
    # Always index every user we have sessions for so household peers are available.
    session_users = sorted(events_by_user)

    if include_history and _jellyfin_ready(settings):
        jf_client = client if client is not None else service._jellyfin_client()
        try:
            user_rows = await jf_client.list_users()
        except (ClientConfigError, ExternalServiceError) as exc:
            diag["history_errors"].append(f"users: {str(exc)[:200]}")
            user_rows = []
        user_ids = {
            str(entry.get("Name") or "").strip(): normalize_item_id(entry.get("Id"))
            for entry in user_rows
            if isinstance(entry, dict) and str(entry.get("Name") or "").strip()
        }
        targets = sorted(set(wanted) | set(session_users))
        if history_usernames is not None:
            history_scope = {str(name).strip() for name in history_usernames if str(name or "").strip()}
            targets = [person for person in targets if person in history_scope]
        for person in targets:
            user_id = user_ids.get(person)
            if not user_id:
                continue
            try:
                played_items = await jf_client.get_played_history_full(user_id)
            except (ClientConfigError, ExternalServiceError) as exc:
                diag["history_errors"].append(f"{person}: {str(exc)[:200]}")
                continue
            diag["history_users"] += 1
            for item in played_items:
                if not isinstance(item, dict):
                    continue
                diag["history_items"] += 1
                event, started, reason = _history_item_event(person, item, library)
                if event is None or started is None:
                    diag["history_skipped"] += 1
                    if reason == "phantom":
                        diag["history_phantom"] += 1
                    continue
                item_id = normalize_item_id(item.get("Id"))
                key = f"{person}\n{item_id}"
                previous = session_starts.get(key, [])
                matching_sessions = [
                    session_event
                    for session_start, session_event in session_events.get(key, [])
                    if abs((started - session_start).total_seconds()) <= DEDUPE_WINDOW_SECONDS
                ]
                duplicate = bool(matching_sessions) or any(
                    abs((started - entry).total_seconds()) <= DEDUPE_WINDOW_SECONDS for entry in previous
                )
                if duplicate:
                    # Keep the Played proof from the history row when it merges into a session:
                    # Jellyfin Played=true means this item was finished even if a sitting was
                    # shorter than the runtime or split over several sittings.
                    for session_event in matching_sessions:
                        session_event["finish_share"] = 1.0
                    diag["history_duplicates"] += 1
                    continue
                events_by_user.setdefault(person, []).append(event)
                diag["history_kept"] += 1

    all_users = sorted(set(events_by_user) | set(wanted))
    users: dict[str, dict[str, Any]] = {}
    for person in all_users:
        events = sorted(
            events_by_user.get(person, []),
            key=lambda item: (str(item.get("started_at") or ""), str(item.get("event_id") or "")),
        )
        users[person] = {"events": events, "titles": _title_aggregates(events)}

    return {
        "schema": VIEWING_SCHEMA,
        "generated_at": v041_timestamp(current),
        "users": users,
    }


# ---------------------------------------------------------------------------
# Per-user library access and hard blocks


async def build_library_access(
    service: Any,
    usernames: list[str] | None = None,
    *,
    diagnostics: dict[str, Any] | None = None,
    client: Any = None,
) -> dict[str, list[str] | None]:
    """Allowed title keys per user from Jellyfin's per-user item listing + policy limit.

    None means "no Jellyfin configured: everything allowed"; an account is never None when a
    Jellyfin server is configured and its policy or access could not be read - it fails closed
    with an empty list.
    """
    from app.core import parental

    settings = _settings_of(service)
    diag = diagnostics if diagnostics is not None else {}
    with service.session_scope() as session:
        library = _LibraryIndex(_library_rows(session))
        names = list(usernames) if usernames is not None else []
        if usernames is None:
            rows = session.scalars(select(PlaybackSession.username).distinct())
            names = sorted({str(name) for name in rows if str(name or "").strip()})

    if not _jellyfin_ready(settings):
        return {name: None for name in names}

    jf_client = client if client is not None else service._jellyfin_client()
    try:
        user_rows = await jf_client.list_users()
    except (ClientConfigError, ExternalServiceError) as exc:
        diag.setdefault("access_errors", []).append(f"users: {str(exc)[:160]}")
        # Fail closed: without the users and their policies nobody is known to be unlimited.
        return {name: [] for name in names}
    entries = {
        str(entry.get("Name") or "").strip(): entry
        for entry in user_rows
        if isinstance(entry, dict) and str(entry.get("Name") or "").strip()
    }
    access: dict[str, list[str] | None] = {}
    rating_index: dict[str, int | None] | None = None
    server_country: str | None = None
    valid_users: list[tuple[str, dict[str, Any] | None, str]] = []
    for name in names:
        entry = entries.get(name)
        user_id = normalize_item_id(entry.get("Id")) if entry is not None else ""
        if not user_id:
            diag.setdefault("access_errors", []).append(f"{name}: no Jellyfin user")
            access[name] = []
            continue
        valid_users.append((name, entry, user_id))

    semaphore = asyncio.Semaphore(ACCESS_MAX_CONCURRENT_USERS)

    async def load_user(
        name: str,
        entry: dict[str, Any] | None,
        user_id: str,
    ) -> tuple[str, dict[str, Any] | None, list[str] | None, str]:
        async with semaphore:
            limit = await parental.resolve_user_limit(jf_client, entry or {})
            if limit is None:
                return name, None, None, "policy"
            try:
                item_ids = await jf_client.get_user_library_item_ids(user_id)
            except (ClientConfigError, ExternalServiceError) as exc:
                return name, None, None, f"access: {str(exc)[:160]}"
            return name, limit, list(item_ids), ""

    loaded = await asyncio.gather(
        *(load_user(name, entry, user_id) for name, entry, user_id in valid_users)
    )
    for name, limit, item_ids, error in loaded:
        if error == "policy":
            diag.setdefault("parental_policy_errors", []).append(name)
            access[name] = []
            continue
        if error or item_ids is None or limit is None:
            diag.setdefault("access_errors", []).append(
                f"{name}: {error.removeprefix('access: ')}"
            )
            access[name] = []
            continue
        keys: set[str] = set()
        for item_id in item_ids:
            title_key = library.title_key_for_item(item_id)
            if title_key:
                keys.add(title_key)
        if limit.get("limited"):
            if server_country is None:
                server_country = await parental.server_country_code(jf_client)
            if rating_index is None:
                rating_index = parental.library_title_rating_index(service, server_country)
            kept = parental.filter_allowed_keys(keys, limit, rating_index)
            blocked = len(keys) - len(kept)
            if blocked:
                diag.setdefault("parental_blocked", {})[name] = blocked
            access[name] = kept
        else:
            access[name] = sorted(keys)
    return {name: access.get(name, []) for name in names}


def _global_exclusion_terms(settings: Any) -> list[str]:
    raw = str(getattr(settings, "global_exclusions", "") or "").replace("\n", ",")
    terms: list[str] = []
    for token in raw.split(","):
        cleaned = token.strip()
        if not cleaned:
            continue
        lowered = cleaned.casefold()
        if lowered.startswith("no "):
            cleaned = cleaned[3:].strip()
        if cleaned:
            terms.append(cleaned.casefold())
    return terms


def build_blocked_title_keys(
    service: Any,
    username: str,
    library_titles: list[dict[str, Any]] | None = None,
) -> list[str]:
    """Vanguarr hard blocks for a user: profile blocked titles plus global exclusion terms."""
    settings = _settings_of(service)
    blocked_titles: set[str] = set()
    try:
        payload = service.profile_store.read_payload(str(username))
    except Exception:  # noqa: BLE001 - a missing/broken profile simply blocks nothing
        payload = {}
    raw_blocked = payload.get("blocked_titles", []) if isinstance(payload, dict) else []
    if isinstance(raw_blocked, list):
        blocked_titles = {str(value).strip().casefold() for value in raw_blocked if str(value or "").strip()}
    exclusion_terms = _global_exclusion_terms(settings)

    if library_titles is None:
        with service.session_scope() as session:
            library_titles = collect_library_titles(session)

    blocked: list[str] = []
    for entry in library_titles:
        title = str(entry.get("title") or "").strip()
        lowered_title = title.casefold()
        if lowered_title and lowered_title in blocked_titles:
            blocked.append(entry["title_key"])
            continue
        genres = [str(genre).casefold() for genre in (entry.get("genres") or [])]
        for term in exclusion_terms:
            if term in lowered_title or any(term in genre for genre in genres):
                blocked.append(entry["title_key"])
                break
    return sorted(set(blocked))


# ---------------------------------------------------------------------------
# Section 5: the input the V-041 recipe consumes


async def build_recipe_input(
    service: Any,
    username: str,
    *,
    now: datetime | None = None,
    merged: dict[str, Any] | None = None,
    library_titles: list[dict[str, Any]] | None = None,
    tmdb_facts: dict[str, dict[str, Any]] | None = None,
    allowed_title_keys: list[str] | None = None,
    blocked_title_keys: list[str] | None = None,
    include_history: bool = True,
) -> dict[str, Any]:
    """Contract section 5 input for one person: library, access, viewing, household, facts."""
    if library_titles is None:
        with service.session_scope() as session:
            library_titles = collect_library_titles(session)
    if tmdb_facts is None:
        tmdb_facts = load_tmdb_facts(service)
    if merged is None:
        merged = await build_merged_viewing(service, now=now, include_history=include_history)
    users = merged.get("users", {}) if isinstance(merged, dict) else {}
    viewing = users.get(username) or {"events": [], "titles": {}}
    household = {other: payload for other, payload in users.items() if other != username}
    if allowed_title_keys is None:
        access = await build_library_access(service, [username])
        allowed_title_keys = access.get(username)
    if blocked_title_keys is None:
        blocked_title_keys = build_blocked_title_keys(service, username, library_titles)
    return {
        "username": username,
        "cutoff_at": None,
        "library_titles": library_titles,
        "allowed_title_keys": allowed_title_keys,
        "blocked_title_keys": blocked_title_keys,
        "viewing": viewing,
        "household": household,
        "tmdb_facts": tmdb_facts,
        "hearts": [],
    }
