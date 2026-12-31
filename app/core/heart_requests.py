"""Heart-to-Seer: per-profile automatic requests for hearts on on-demand titles.

A profile can switch this on with a heart request mode (off, first season, all seasons). When it is on,
hearts on on-demand (Gelato) titles found by the heart poll are queued once per profile and title, wait
ten minutes, and are then filed with Seer. The heart is the whole decision: no score, no AI vote.

The module owns the queue rules (baseline, wait, cancel, local copy, already requested, weekly limit,
retries) and the decision-log rows. It is called from VanguarrService and the scheduler; nothing here
talks to a live service in tests.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import func, or_, select

from app.core.models import DecisionLog, HeartRequest, LibraryMedia, RequestedMedia


logger = logging.getLogger("vanguarr.heart_requests")

HEART_MODE_OFF = "off"
HEART_MODE_FIRST_SEASON = "first_season"
HEART_MODE_ALL_SEASONS = "all_seasons"
HEART_MODES: tuple[str, ...] = (HEART_MODE_OFF, HEART_MODE_FIRST_SEASON, HEART_MODE_ALL_SEASONS)

DEFAULT_WEEKLY_LIMIT = 5
MAX_WEEKLY_LIMIT = 100
WAIT_MINUTES = 10
MAX_ATTEMPTS = 3
RETRY_BACKOFF_MINUTES = 15

HEART_DECISION_SOURCE = "heart"
HEART_ENGINE = "heart_requests"

_OPEN_STATES = ("pending", "submitting")


# ---------------------------------------------------------------------------
# Profile settings
# ---------------------------------------------------------------------------


def normalize_heart_settings(raw: Any) -> dict[str, Any]:
    """Return the stored heart request settings for one profile, with safe defaults."""

    source = raw if isinstance(raw, dict) else {}
    mode = str(source.get("mode") or HEART_MODE_OFF).strip().lower()
    if mode not in HEART_MODES:
        mode = HEART_MODE_OFF

    seer_user_id: int | None = None
    raw_user = source.get("seer_user_id")
    if raw_user not in (None, ""):
        try:
            parsed_user = int(raw_user)
        except (TypeError, ValueError):
            parsed_user = 0
        if parsed_user > 0:
            seer_user_id = parsed_user

    raw_limit = source.get("weekly_limit")
    try:
        weekly_limit = int(raw_limit) if raw_limit not in (None, "") else DEFAULT_WEEKLY_LIMIT
    except (TypeError, ValueError):
        weekly_limit = DEFAULT_WEEKLY_LIMIT
    weekly_limit = max(1, min(MAX_WEEKLY_LIMIT, weekly_limit))

    raw_baseline = source.get("baseline_item_ids")
    baseline_item_ids = sorted(
        {
            str(item_id).strip()
            for item_id in (raw_baseline if isinstance(raw_baseline, list) else [])
            if str(item_id).strip()
        }
    )
    baseline_at = str(source.get("baseline_at") or "").strip() or None
    if mode == HEART_MODE_OFF:
        baseline_at = None
        baseline_item_ids = []

    return {
        "mode": mode,
        "seer_user_id": seer_user_id,
        "weekly_limit": weekly_limit,
        "baseline_at": baseline_at,
        "baseline_item_ids": baseline_item_ids,
    }


def parse_on_demand_libraries(raw: Any) -> list[str]:
    return [name.strip() for name in str(raw or "").split(",") if name.strip()]


# ---------------------------------------------------------------------------
# Jellyfin item helpers
# ---------------------------------------------------------------------------


def _normalize_jellyfin_id(value: Any) -> str:
    return str(value or "").strip().replace("-", "").lower()


def resolve_on_demand_targets(
    folders: list[dict[str, Any]],
    library_names: list[str],
) -> tuple[list[str], set[str]]:
    """Return (path roots, library item ids) for the configured on-demand libraries."""

    wanted = {name.strip().lower() for name in library_names if str(name).strip()}
    roots: list[str] = []
    item_ids: set[str] = set()
    for folder in folders:
        if not isinstance(folder, dict):
            continue
        if str(folder.get("name") or "").strip().lower() not in wanted:
            continue
        item_id = _normalize_jellyfin_id(folder.get("item_id"))
        if item_id:
            item_ids.add(item_id)
        for location in folder.get("locations") or []:
            root = str(location or "").strip().rstrip("/\\")
            if root:
                roots.append(root)
    return roots, item_ids


def item_is_on_demand(item: dict[str, Any], *, roots: list[str], library_item_ids: set[str]) -> bool:
    path = str(item.get("Path") or "").strip()
    if path:
        for root in roots:
            if path == root or path.startswith(root + "/") or path.startswith(root + "\\"):
                return True
    parent_id = _normalize_jellyfin_id(item.get("ParentId"))
    return bool(parent_id and parent_id in library_item_ids)


def item_media_type(item: dict[str, Any]) -> str | None:
    item_type = str(item.get("Type") or "")
    if item_type == "Movie":
        return "movie"
    if item_type == "Series":
        return "tv"
    return None


def item_external_ids(item: dict[str, Any]) -> dict[str, str]:
    provider_ids = item.get("ProviderIds")
    if not isinstance(provider_ids, dict):
        return {}
    result: dict[str, str] = {}
    for key, names in (
        ("tmdb", ("Tmdb", "tmdb", "TMDB")),
        ("tvdb", ("Tvdb", "tvdb", "TVDB")),
        ("imdb", ("Imdb", "imdb", "IMDB")),
    ):
        for name in names:
            value = provider_ids.get(name)
            if value not in (None, ""):
                result[key] = str(value).strip()
                break
    return result


def item_title(item: dict[str, Any], media_type: str) -> str:
    if media_type == "tv":
        return str(item.get("SeriesName") or item.get("Name") or "Unknown TV").strip()
    return str(item.get("Name") or "Unknown Movie").strip()


def heart_title_key(media_type: str, external_ids: dict[str, str], title: str) -> str:
    for key in ("tmdb", "tvdb", "imdb"):
        if external_ids.get(key):
            return f"{media_type}:{key}:{external_ids[key]}"
    return f"{media_type}:title:{title.strip().lower()}"


def seasons_for_mode(mode: str, media_type: str) -> list[int] | str | None:
    if media_type != "tv":
        return None
    if mode == HEART_MODE_ALL_SEASONS:
        return "all"
    return [1]


def _iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.replace(microsecond=0).isoformat() + "Z"


def _coerce_int(value: Any) -> int | None:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed


def _result_reports_existing_request(result: Any) -> bool:
    message = str(getattr(result, "message", "") or "").strip().lower()
    return any(
        phrase in message
        for phrase in (
            "already requested",
            "already exists",
            "already been requested",
            "request already exists",
            "already available",
            "already in",
        )
    )


# ---------------------------------------------------------------------------
# Decision-log rows
# ---------------------------------------------------------------------------


def _write_log_row(
    session: Any,
    *,
    username: str,
    media_type: str,
    media_id: int,
    media_title: str,
    decision: str,
    requested: bool,
    request_id: int | None,
    reasoning: str,
    error: str | None = None,
    detail: dict[str, Any] | None = None,
) -> None:
    session.add(
        DecisionLog(
            engine=HEART_ENGINE,
            username=username,
            media_type=media_type,
            media_id=media_id,
            media_title=media_title,
            source=HEART_DECISION_SOURCE,
            decision=decision,
            confidence=1.0,
            threshold=0.0,
            requested=requested,
            request_id=request_id,
            reasoning=reasoning,
            payload_json=json.dumps(detail or {}, ensure_ascii=True),
            error=error,
        )
    )


# ---------------------------------------------------------------------------
# Heart listing and baseline
# ---------------------------------------------------------------------------


async def _jellyfin_users_by_name(service: Any) -> dict[str, str]:
    users = await service.media_server.list_users()
    mapping: dict[str, str] = {}
    for user in users or []:
        if not isinstance(user, dict):
            continue
        name = str(user.get("Name") or "").strip()
        user_id = str(user.get("Id") or "").strip()
        if name and user_id:
            mapping[name.lower()] = user_id
    return mapping


async def _favorite_items(service: Any, username: str, user_id: str) -> list[dict[str, Any]]:
    """List the user's hearts. Raises on a media server failure so the caller can skip the profile.

    This deliberately does not go through `VanguarrService._load_user_favorite_items`, which swallows
    errors and returns an empty list: an empty list here would look like every heart was removed and
    would cancel queued requests.
    """

    get_favorite_items = getattr(service.media_server, "get_favorite_items", None)
    if not callable(get_favorite_items):
        raise RuntimeError("The active media server does not expose hearted items.")
    items = await get_favorite_items(user_id)
    return [item for item in (items or []) if isinstance(item, dict)]


async def _on_demand_targets(service: Any) -> tuple[list[str], set[str], str | None]:
    """Resolve configured on-demand libraries to path roots and library ids.

    Returns (roots, library_item_ids, error_message). An empty configured list is an error message
    telling the operator to set On-Demand Libraries.
    """

    library_names = parse_on_demand_libraries(service.settings.on_demand_libraries)
    if not library_names:
        return [], set(), "On-Demand Libraries is not configured, so no title is treated as on demand."
    client = service._jellyfin_client()
    if client is None:
        return [], set(), "Heart requests need Jellyfin; the active media server is not Jellyfin."
    try:
        raw_folders = await client.get_library_folders()
    except Exception as exc:  # pragma: no cover - defensive path, fakes cover the happy path
        logger.warning("Heart requests could not read Jellyfin libraries: %s", exc)
        return [], set(), f"Could not read Jellyfin libraries: {exc}"
    folders = [
        normalized
        for normalized in (service._normalize_library_folder(folder) for folder in raw_folders or [])
        if normalized is not None
    ]
    roots, item_ids = resolve_on_demand_targets(folders, library_names)
    if not roots and not item_ids:
        return [], set(), (
            "None of the configured On-Demand Libraries matched a Jellyfin library: "
            + ", ".join(library_names)
        )
    return roots, item_ids, None


def _heart_item_ids(items: list[dict[str, Any]]) -> set[str]:
    return {str(item.get("Id") or "").strip() for item in items if str(item.get("Id") or "").strip()}


def clear_open_requests(service: Any, username: str) -> int:
    """Drop queued but not yet submitted heart requests for one profile.

    Used when the mode is switched off (nothing queued may fire later) and when a new baseline is
    taken (hearts from before the switch must not be requested).
    """

    with service.session_scope() as session:
        rows = list(
            session.scalars(
                select(HeartRequest).where(
                    HeartRequest.username == username,
                    HeartRequest.state.in_(_OPEN_STATES),
                )
            )
        )
        for row in rows:
            session.delete(row)
        return len(rows)


async def capture_heart_baseline(service: Any, username: str, *, now: datetime | None = None) -> dict[str, Any]:
    """Record the profile's current hearts as the baseline. Only hearts added later count."""

    moment = now or datetime.utcnow()
    payload = service.profile_store.read_payload(username)
    settings = normalize_heart_settings(payload.get("heart_requests"))
    if settings["mode"] == HEART_MODE_OFF:
        return settings

    baseline_ids: list[str] = []
    error: str | None = None
    try:
        users = await _jellyfin_users_by_name(service)
        user_id = users.get(username.strip().lower())
        if user_id is None:
            error = f"{username} is not a media server user, so no heart baseline was recorded."
        else:
            items = await _favorite_items(service, username, user_id)
            baseline_ids = sorted(_heart_item_ids(items))
    except Exception as exc:
        error = f"Could not read hearts for {username}: {exc}"
        logger.warning("Heart baseline capture failed for user=%s: %s", username, exc)

    if error is None:
        payload["heart_requests"] = {
            **settings,
            "baseline_at": _iso(moment),
            "baseline_item_ids": baseline_ids,
        }
        service.profile_store.write_payload(username, service._normalize_saved_profile_payload(username, payload))
    return {"baseline_item_ids": baseline_ids, "baseline_at": _iso(moment) if error is None else None, "error": error}


# ---------------------------------------------------------------------------
# Skips checked before a due heart request is submitted
# ---------------------------------------------------------------------------


def _local_copy_exists(
    session: Any,
    *,
    media_type: str,
    external_ids: dict[str, str],
    title: str,
    production_year: int | None,
) -> bool:
    conditions = []
    tmdb_id = _coerce_int(external_ids.get("tmdb"))
    tvdb_id = _coerce_int(external_ids.get("tvdb"))
    imdb_id = str(external_ids.get("imdb") or "").strip()
    if tmdb_id is not None:
        conditions.append(LibraryMedia.tmdb_id == tmdb_id)
    if tvdb_id is not None:
        conditions.append(LibraryMedia.tvdb_id == tvdb_id)
    if imdb_id:
        conditions.append(LibraryMedia.imdb_id == imdb_id)
    if not conditions:
        conditions.append(func.lower(LibraryMedia.title) == title.strip().lower())

    rows = session.scalars(
        select(LibraryMedia).where(
            LibraryMedia.on_demand.is_(False),
            LibraryMedia.media_type == media_type,
            or_(*conditions),
        )
    )
    for row in rows:
        if tmdb_id is not None and row.tmdb_id == tmdb_id:
            return True
        if tvdb_id is not None and row.tvdb_id == tvdb_id:
            return True
        if imdb_id and row.imdb_id == imdb_id:
            return True
        # Title-only fallback: only trust it when the years do not contradict each other.
        if str(row.title or "").strip().lower() == title.strip().lower():
            if production_year is None or row.production_year is None or row.production_year == production_year:
                return True
    return False


def _already_requested(
    session: Any,
    *,
    username: str,
    media_type: str,
    tmdb_id: int | None,
    title: str,
) -> bool:
    conditions = [func.lower(RequestedMedia.media_title) == title.strip().lower()]
    if tmdb_id is not None:
        conditions.append(RequestedMedia.media_id == tmdb_id)
    rows = session.scalars(
        select(RequestedMedia).where(
            RequestedMedia.username == username,
            RequestedMedia.media_type == media_type,
            or_(*conditions),
        )
    )
    return rows.first() is not None


def _weekly_submission_count(session: Any, *, username: str, now: datetime) -> int:
    window_start = now - timedelta(days=7)
    rows = session.scalars(
        select(HeartRequest).where(
            HeartRequest.username == username,
            HeartRequest.state == "submitted",
            HeartRequest.submitted_at.is_not(None),
            HeartRequest.submitted_at >= window_start,
        )
    )
    return len(list(rows))


# ---------------------------------------------------------------------------
# Poll
# ---------------------------------------------------------------------------


def _profile_payload_heart_settings(payload: dict[str, Any]) -> dict[str, Any]:
    return normalize_heart_settings(payload.get("heart_requests"))


async def run_heart_request_poll(
    service: Any,
    *,
    trigger_source: str = "manual",
    now: datetime | None = None,
) -> dict[str, Any]:
    """One heart poll: baseline capture, queue new on-demand hearts, process due ones."""

    moment = now or datetime.utcnow()
    summary: dict[str, Any] = {
        "profiles_checked": 0,
        "queued": 0,
        "requested": 0,
        "skipped": 0,
        "cancelled": 0,
        "failures": 0,
        "baselines": 0,
        "errors": [],
        "notes": [],
    }

    active_profiles: list[tuple[str, dict[str, Any], dict[str, Any]]] = []
    for username in service.list_profiles():
        payload = service.profile_store.read_payload(username)
        settings = _profile_payload_heart_settings(payload)
        if settings["mode"] == HEART_MODE_OFF:
            continue
        if not service.is_profile_enabled(username):
            summary["notes"].append(f"{username} has heart requests on but is disabled for live requests.")
            continue
        active_profiles.append((username, payload, settings))

    if not active_profiles:
        summary["summary"] = "No enabled profile has heart requests on."
        return summary

    roots, library_item_ids, target_error = await _on_demand_targets(service)
    if target_error:
        # A configuration gap, not a per-title skip: log it, but do not fill the War Room with a row
        # on every poll.
        logger.warning("Heart poll skipped: %s", target_error)
        summary["errors"].append(target_error)
        summary["summary"] = f"Heart poll skipped: {target_error}"
        return summary

    try:
        users_by_name = await _jellyfin_users_by_name(service)
    except Exception as exc:
        summary["errors"].append(str(exc))
        summary["summary"] = f"Heart poll failed while listing media server users: {exc}"
        return summary

    for username, payload, settings in active_profiles:
        user_id = users_by_name.get(username.strip().lower())
        if user_id is None:
            summary["notes"].append(f"{username} is not a media server user; skipped.")
            continue

        try:
            favorites = await _favorite_items(service, username, user_id)
        except Exception as exc:
            summary["errors"].append(f"{username}: {exc}")
            logger.warning("Heart poll could not read hearts for user=%s: %s", username, exc)
            continue

        summary["profiles_checked"] += 1
        heart_ids = _heart_item_ids(favorites)

        if not settings["baseline_at"]:
            payload["heart_requests"] = {
                **settings,
                "baseline_at": _iso(moment),
                "baseline_item_ids": sorted(heart_ids),
            }
            service.profile_store.write_payload(
                username,
                service._normalize_saved_profile_payload(username, payload),
            )
            summary["baselines"] += 1
            service.record_operation_event(
                engine=HEART_ENGINE,
                username=username,
                media_type="profile",
                media_title=f"Heart baseline recorded for {username}",
                source=HEART_DECISION_SOURCE,
                decision="BASELINE",
                reasoning=(
                    f"Heart requests were switched on for {username}; {len(heart_ids)} existing heart(s) "
                    "are the baseline and only hearts added later are requested."
                ),
                detail_payload={"trigger": trigger_source, "baseline_count": len(heart_ids)},
            )
            continue

        baseline_ids = set(settings["baseline_item_ids"])
        on_demand_hearts = [
            item
            for item in favorites
            if item_is_on_demand(item, roots=roots, library_item_ids=library_item_ids)
            and item_media_type(item) is not None
        ]
        current_keys: dict[str, dict[str, Any]] = {}
        for item in on_demand_hearts:
            media_type = item_media_type(item) or ""
            external_ids = item_external_ids(item)
            title = item_title(item, media_type)
            current_keys[heart_title_key(media_type, external_ids, title)] = {
                "item": item,
                "media_type": media_type,
                "external_ids": external_ids,
                "title": title,
                "item_id": str(item.get("Id") or "").strip(),
            }

        # Queue hearts that are new since the baseline.
        with service.session_scope() as session:
            existing_keys = {
                (row.media_type, row.title_key)
                for row in session.scalars(select(HeartRequest).where(HeartRequest.username == username))
            }
            for title_key, entry in current_keys.items():
                if entry["item_id"] in baseline_ids:
                    continue
                if (entry["media_type"], title_key) in existing_keys:
                    continue
                session.add(
                    HeartRequest(
                        username=username,
                        jellyfin_item_id=entry["item_id"],
                        media_type=entry["media_type"],
                        title_key=title_key,
                        title=entry["title"],
                        external_ids_json=json.dumps(entry["external_ids"], ensure_ascii=True),
                        state="pending",
                        due_at=moment + timedelta(minutes=WAIT_MINUTES),
                        attempts=0,
                        payload_json=json.dumps(entry["item"], ensure_ascii=True),
                    )
                )
                existing_keys.add((entry["media_type"], title_key))
                summary["queued"] += 1

        await _process_due_requests(
            service,
            username=username,
            settings=settings,
            heart_ids=heart_ids,
            current_keys=current_keys,
            now=moment,
            summary=summary,
        )

    summary["summary"] = (
        f"Heart poll checked {summary['profiles_checked']} profile(s): queued {summary['queued']}, "
        f"requested {summary['requested']}, skipped {summary['skipped']}, cancelled {summary['cancelled']}, "
        f"failures {summary['failures']}, baselines {summary['baselines']}."
    )
    return summary


async def _process_due_requests(
    service: Any,
    *,
    username: str,
    settings: dict[str, Any],
    heart_ids: set[str],
    current_keys: dict[str, dict[str, Any]],
    now: datetime,
    summary: dict[str, Any],
) -> None:
    with service.session_scope() as session:
        due_rows = list(
            session.scalars(
                select(HeartRequest)
                .where(
                    HeartRequest.username == username,
                    HeartRequest.state.in_(_OPEN_STATES),
                    HeartRequest.due_at <= now,
                )
                .order_by(HeartRequest.due_at.asc(), HeartRequest.id.asc())
            )
        )

    for row in due_rows:
        rid = row.id
        title = row.title
        media_type = row.media_type
        title_key = row.title_key
        try:
            external_ids = json.loads(row.external_ids_json or "{}")
        except ValueError:
            external_ids = {}
        tmdb_id = _coerce_int(external_ids.get("tmdb"))
        tvdb_id = _coerce_int(external_ids.get("tvdb"))

        # 1. Heart removed during the wait: cancel and forget the row so a later re-heart waits again.
        if row.jellyfin_item_id not in heart_ids and title_key not in current_keys:
            with service.session_scope() as session:
                stored = session.get(HeartRequest, rid)
                if stored is not None:
                    session.delete(stored)
                _write_log_row(
                    session,
                    username=username,
                    media_type=media_type,
                    media_id=tmdb_id or 0,
                    media_title=title,
                    decision="CANCELLED",
                    requested=False,
                    request_id=None,
                    reasoning=(
                        f"Heart for {title} was removed within {WAIT_MINUTES} minutes, so nothing was requested."
                    ),
                    detail={"trigger": "heart_removed_before_due"},
                )
            summary["cancelled"] += 1
            continue

        # 2. Already a real local copy?
        with service.session_scope() as session:
            payload_item = json.loads(row.payload_json or "{}") if row.payload_json else {}
            production_year = _coerce_int(payload_item.get("ProductionYear"))
            local_copy = _local_copy_exists(
                session,
                media_type=media_type,
                external_ids=external_ids,
                title=title,
                production_year=production_year,
            )
            already_requested = _already_requested(
                session,
                username=username,
                media_type=media_type,
                tmdb_id=tmdb_id,
                title=title,
            )
            weekly_count = _weekly_submission_count(session, username=username, now=now)

        if local_copy:
            with service.session_scope() as session:
                stored = session.get(HeartRequest, rid)
                if stored is not None:
                    stored.state = "skipped"
                    stored.last_error = None
                _write_log_row(
                    session,
                    username=username,
                    media_type=media_type,
                    media_id=tmdb_id or 0,
                    media_title=title,
                    decision="SKIP",
                    requested=False,
                    request_id=None,
                    reasoning=f"Hearted {title} is on demand, but a local copy is already in the library.",
                    detail={"skip_reason": "local_copy_exists"},
                )
            summary["skipped"] += 1
            continue

        if already_requested:
            with service.session_scope() as session:
                stored = session.get(HeartRequest, rid)
                if stored is not None:
                    stored.state = "skipped"
                    stored.last_error = None
                _write_log_row(
                    session,
                    username=username,
                    media_type=media_type,
                    media_id=tmdb_id or 0,
                    media_title=title,
                    decision="SKIP",
                    requested=False,
                    request_id=None,
                    reasoning=f"Hearted {title} is already tracked as a request for {username}.",
                    detail={"skip_reason": "already_requested"},
                )
            summary["skipped"] += 1
            continue

        if weekly_count >= int(settings["weekly_limit"]):
            with service.session_scope() as session:
                stored = session.get(HeartRequest, rid)
                if stored is not None:
                    stored.state = "skipped"
                    stored.last_error = None
                _write_log_row(
                    session,
                    username=username,
                    media_type=media_type,
                    media_id=tmdb_id or 0,
                    media_title=title,
                    decision="SKIP",
                    requested=False,
                    request_id=None,
                    reasoning=(
                        f"Heart request for {title} skipped: {username} already reached the weekly limit of "
                        f"{settings['weekly_limit']} heart request(s)."
                    ),
                    detail={"skip_reason": "weekly_limit", "weekly_limit": settings["weekly_limit"]},
                )
            summary["skipped"] += 1
            continue

        if tmdb_id is None:
            with service.session_scope() as session:
                stored = session.get(HeartRequest, rid)
                if stored is not None:
                    stored.state = "skipped"
                    stored.last_error = None
                _write_log_row(
                    session,
                    username=username,
                    media_type=media_type,
                    media_id=0,
                    media_title=title,
                    decision="SKIP",
                    requested=False,
                    request_id=None,
                    reasoning=(
                        f"Hearted {title} has no TMDb id on the Jellyfin item, so Seer cannot be asked for it."
                    ),
                    detail={"skip_reason": "no_tmdb_id"},
                )
            summary["skipped"] += 1
            continue

        # 3. Submit.
        with service.session_scope() as session:
            stored = session.get(HeartRequest, rid)
            if stored is None:
                continue
            stored.state = "submitting"
            stored.attempts = int(stored.attempts or 0) + 1

        seasons = seasons_for_mode(settings["mode"], media_type)
        try:
            result = await service.seer.request_media(
                media_type,
                tmdb_id,
                tvdb_id=tvdb_id,
                seasons=seasons,
                seer_user_id=settings["seer_user_id"],
            )
        except Exception as exc:
            error_text = str(exc).strip() or exc.__class__.__name__
            with service.session_scope() as session:
                stored = session.get(HeartRequest, rid)
                attempts = int(stored.attempts or 0) if stored is not None else MAX_ATTEMPTS
                final = attempts >= MAX_ATTEMPTS
                if stored is not None:
                    stored.last_error = error_text
                    stored.state = "failed" if final else "pending"
                    stored.due_at = now + timedelta(minutes=RETRY_BACKOFF_MINUTES * max(1, attempts))
                _write_log_row(
                    session,
                    username=username,
                    media_type=media_type,
                    media_id=tmdb_id,
                    media_title=title,
                    decision="FAILED" if final else "RETRY",
                    requested=False,
                    request_id=None,
                    reasoning=(
                        f"Seer request for hearted {title} failed (attempt {attempts} of {MAX_ATTEMPTS})"
                        + (": giving up." if final else f"; retrying in {RETRY_BACKOFF_MINUTES * max(1, attempts)} minutes.")
                    ),
                    error=error_text,
                    detail={"attempts": attempts, "final": final},
                )
            if final:
                summary["failures"] += 1
                summary["errors"].append(f"{username}::{title}: {error_text}")
            continue

        created = bool(getattr(result, "created", False))
        request_id = getattr(result, "request_id", None)
        message = str(getattr(result, "message", "") or "").strip()

        if created:
            with service.session_scope() as session:
                stored = session.get(HeartRequest, rid)
                if stored is not None:
                    stored.state = "submitted"
                    stored.submitted_at = now
                    stored.seer_request_id = request_id
                    stored.last_error = None

                existing_request = session.scalar(
                    select(RequestedMedia).where(
                        RequestedMedia.username == username,
                        RequestedMedia.media_type == media_type,
                        RequestedMedia.media_id == tmdb_id,
                    )
                )
                if existing_request is None:
                    session.add(
                        RequestedMedia(
                            username=username,
                            media_type=media_type,
                            media_id=tmdb_id,
                            media_title=title,
                            source=HEART_DECISION_SOURCE,
                            seer_request_id=request_id,
                        )
                    )
                elif request_id is not None and existing_request.seer_request_id is None:
                    existing_request.seer_request_id = request_id

                _write_log_row(
                    session,
                    username=username,
                    media_type=media_type,
                    media_id=tmdb_id,
                    media_title=title,
                    decision="REQUEST",
                    requested=True,
                    request_id=request_id,
                    reasoning=(
                        f"{username} hearted {title} on demand; heart requests are on, so it was sent to Seer "
                        f"after the {WAIT_MINUTES}-minute wait."
                    ),
                    detail={"source": "heart", "seasons": seasons},
                )
            summary["requested"] += 1
            continue

        # Seer did not create a request.
        if request_id is not None or _result_reports_existing_request(result):
            with service.session_scope() as session:
                stored = session.get(HeartRequest, rid)
                if stored is not None:
                    stored.state = "skipped"
                    stored.seer_request_id = request_id
                    stored.last_error = None
                _write_log_row(
                    session,
                    username=username,
                    media_type=media_type,
                    media_id=tmdb_id,
                    media_title=title,
                    decision="SKIP",
                    requested=False,
                    request_id=request_id,
                    reasoning=(
                        f"Hearted {title} is already requested or available in Seer"
                        + (f" (request {request_id})." if request_id is not None else ".")
                    ),
                    detail={"skip_reason": "already_in_seer"},
                )
            summary["skipped"] += 1
            continue

        error_text = message or f"Seer returned HTTP {getattr(result, 'status_code', 'error')} without creating a request."
        with service.session_scope() as session:
            stored = session.get(HeartRequest, rid)
            attempts = int(stored.attempts or 0) if stored is not None else MAX_ATTEMPTS
            final = attempts >= MAX_ATTEMPTS
            if stored is not None:
                stored.last_error = error_text
                stored.state = "failed" if final else "pending"
                stored.due_at = now + timedelta(minutes=RETRY_BACKOFF_MINUTES * max(1, attempts))
            _write_log_row(
                session,
                username=username,
                media_type=media_type,
                media_id=tmdb_id,
                media_title=title,
                decision="FAILED" if final else "RETRY",
                requested=False,
                request_id=None,
                reasoning=(
                    f"Seer did not create a request for hearted {title} (attempt {attempts} of {MAX_ATTEMPTS})"
                    + (": giving up." if final else "; retrying later.")
                ),
                error=error_text,
                detail={"attempts": attempts, "final": final, "status_code": getattr(result, "status_code", None)},
            )
        if final:
            summary["failures"] += 1
            summary["errors"].append(f"{username}::{title}: {error_text}")
