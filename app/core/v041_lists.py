"""V-041 fast list refresh: the recipe path with NO model calls.

When the V-041 recipe (`scoring_version = v041_recipe`) is active, Vanguarr rebuilds each
person's Suggested For You snapshot and Stremio catalog from the merged viewing record, the
library titles and the cached TMDb facts, using the pure `v041_scoring.score_recipe` function.
The path runs daily and shortly after someone finishes something (the viewing-record sync calls
`refresh_v041_lists` when a session reached 90% of the title's runtime), and every shown list is
recorded with the scoring version so real use can be measured.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any, Callable

from sqlalchemy import delete, func, select

from app.api.base import ClientConfigError, ExternalServiceError
from app.core.library_facts import collect_library_titles, load_tmdb_facts
from app.core.models import LibraryMedia, ListImpression, PlaybackSession, StremioCatalogItem, SuggestedMedia, V041State
from app.core.v041_contract import v041_timestamp, v041_title_key
from app.core.viewing_merge import (
    _LibraryIndex,
    _jellyfin_ready,
    _library_rows,
    build_blocked_title_keys,
    build_library_access,
    build_merged_viewing,
    build_recipe_input,
)
from app.core import viewing_record

logger = logging.getLogger("vanguarr.v041_lists")

ENGINE = "v041_lists"
ENGINE_LABEL = "V-041 Lists"
SCORING_VERSION = "v041_recipe"
# One-time milestone: the date the first fill was first observed complete. Stored once and
# never removed: later gaps (a new title, a stale fact, a new session without details) only
# mean those few titles score with what is known, and never turn the recipe off again.
FIRST_FILL_KEY = "first_fill_complete_at"
STREMIO_TYPE_BY_MEDIA = {"movie": "movie", "tv": "series"}


def _settings_of(service: Any) -> Any:
    settings = service.settings
    if hasattr(settings, "snapshot"):
        return settings.snapshot()
    return settings


def _scoring_version(settings: Any) -> str:
    return str(getattr(settings, "scoring_version", "baseline") or "baseline").strip().lower()


def _default_scorer() -> Callable[..., dict[str, Any]] | None:
    """The V-041 recipe scorer lands with the scoring branch; absent it, the path skips."""
    try:
        from app.core import v041_scoring
    except Exception:  # noqa: BLE001 - the recipe module is optional on a data-only branch
        return None
    scorer = getattr(v041_scoring, "score_recipe", None)
    return scorer if callable(scorer) else None


def _json_list(value: Any) -> list[str]:
    try:
        items = json.loads(value) if isinstance(value, str) else value
    except (TypeError, ValueError):
        items = []
    if not isinstance(items, list):
        return []
    return [str(item).strip() for item in items if str(item or "").strip()]


def _read_first_fill_at(service: Any) -> str | None:
    with service.session_scope() as session:
        row = session.get(V041State, FIRST_FILL_KEY)
        value = str(row.value or "").strip() if row is not None else ""
    return value or None


def _record_first_fill_at(service: Any, moment: datetime) -> str:
    stamp = v041_timestamp(moment) or ""
    with service.session_scope() as session:
        row = session.get(V041State, FIRST_FILL_KEY)
        if row is None:
            session.add(V041State(key=FIRST_FILL_KEY, value=stamp, recorded_at=moment))
            try:
                session.commit()
            except Exception:  # noqa: BLE001 - a concurrent writer already stored the milestone
                session.rollback()
                existing = session.get(V041State, FIRST_FILL_KEY)
                if existing is not None and str(existing.value or "").strip():
                    return str(existing.value).strip()
                raise
        elif not str(row.value or "").strip():
            row.value = stamp
            session.commit()
    return stamp


def _library_title_count(service: Any) -> int:
    with service.session_scope() as session:
        return int(session.scalar(select(func.count()).select_from(LibraryMedia)) or 0)


def library_sync_needed(service: Any) -> bool:
    """True while the library is empty and Library Sync can and should index it now."""
    settings = _settings_of(service)
    if not bool(getattr(settings, "library_sync_enabled", False)):
        return False
    if not _jellyfin_ready(settings):
        return False
    return _library_title_count(service) == 0


def kickoff_library_sync_if_empty(
    service: Any, runner: Any, *, source: str = "startup"
) -> list[str]:
    """Start Library Sync when the library has no titles yet (fresh install).

    Independent of TMDb. Existing installs with a filled library do nothing here; a library
    sync that is disabled or a media server that is not configured yet also starts nothing.
    """
    if not library_sync_needed(service):
        return []
    started, _message = runner.launch_library_sync(source=source)
    if started:
        logger.info("Library is empty; Library Sync started (%s).", source)
        return ["library_sync"]
    return []


def kickoff_viewing_record_if_import_pending(
    service: Any, runner: Any, *, source: str = "library_sync"
) -> list[str]:
    """Start the viewing-record import when it is pending and its sources are usable.

    Used when the first Library Sync starts from the settings page or succeeds after a retry:
    the play history should not wait for its own 5-minute cron run.
    """
    try:
        from app.core import viewing_record

        settings = _settings_of(service)
        if not bool(getattr(settings, "viewing_record_enabled", True)):
            return []
        if not _jellyfin_ready(settings):
            return []
        if not viewing_record.import_pending(service):
            return []
    except Exception:  # noqa: BLE001 - a failed check must not block the library kickoff
        return []
    started, _message = runner.launch_viewing_record(source=source)
    if started:
        logger.info("Playback history import is pending; Viewing Record started (%s).", source)
        return ["viewing_record"]
    return []


def fill_status(service: Any, *, now: datetime | None = None) -> dict[str, Any]:
    """Whether the V-041 first fill has been reached, plus what is waiting right now.

    The first fill is a one-time milestone: the first time it is observed complete (facts for
    every library title, every session's item details, the Playback Reporting import caught
    up) the date is stored in ``v041_state`` and the fill stays complete forever. Existing
    installs whose fill is done already are derived the same way on the first check. Later
    gaps (a new title without facts, a fact past its 180-day refresh, a new session without
    details) only show up as pending counts: those titles score with what is known, and the
    lists never fall back to the older writers.
    """
    from app.core import library_facts, viewing_record

    settings = _settings_of(service)
    current = now or datetime.utcnow()
    # An empty library is never a complete first fill: lists wait for Library Sync to index
    # titles (a brand-new install has no titles until it runs).
    library_titles = _library_title_count(service)
    library_empty = library_titles == 0
    library_sync_enabled = bool(getattr(settings, "library_sync_enabled", False))
    media_server_ready = _jellyfin_ready(settings)
    # Without TMDb there is nothing to fetch: the facts fill cannot run, so it must not hold
    # the first fill back. Scoring falls back to the library genres and overviews.
    tmdb_enabled = False
    try:
        tmdb_enabled = bool(getattr(getattr(service, "tmdb", None), "enabled", False))
    except Exception:  # noqa: BLE001 - a broken TMDb settings object must not block the fill
        tmdb_enabled = False
    facts_pending = (
        library_facts.count_pending_facts(service, now=now) if tmdb_enabled else 0
    )
    details_pending = viewing_record.count_pending_item_details(service)
    import_pending = viewing_record.import_pending(service)
    completed_at = _read_first_fill_at(service)
    if (
        completed_at is None
        and not library_empty
        and facts_pending == 0
        and details_pending == 0
        and not import_pending
    ):
        completed_at = _record_first_fill_at(service, current) or None
    return {
        "facts_pending": facts_pending,
        "details_pending": details_pending,
        "import_pending": import_pending,
        "library_empty": library_empty,
        "library_titles": library_titles,
        "library_sync_enabled": library_sync_enabled,
        "media_server_ready": media_server_ready,
        "completed_at": completed_at,
        "complete": completed_at is not None,
    }


def kickoff_fill_if_pending(service: Any, runner: Any) -> list[str]:
    """Start the first-fill background passes after an upgrade when their sources are usable."""
    settings = _settings_of(service)
    fill = fill_status(service)
    launched: list[str] = []
    tmdb_enabled = False
    try:
        tmdb_enabled = bool(getattr(getattr(service, "tmdb", None), "enabled", False))
    except Exception:  # noqa: BLE001 - a broken TMDb settings object must not break startup
        tmdb_enabled = False
    if fill["facts_pending"] and tmdb_enabled:
        started, _message = runner.launch_library_facts(source="upgrade")
        if started:
            launched.append("library_facts")
    if (fill["details_pending"] or fill["import_pending"]) and _jellyfin_ready(settings):
        started, _message = runner.launch_viewing_record(source="upgrade")
        if started:
            launched.append("viewing_record")
    if launched:
        logger.info("V-041 first fill kicked off: %s (fill=%s)", ", ".join(launched), fill)
    return launched


class _RefreshCoalescer:
    """Collapse overlapping suggestion/Stremio triggers into as few recipe refreshes as possible."""

    def __init__(self) -> None:
        self.running = False
        self.current_all = False
        self.current_users: set[str] = set()
        self.pending_all = False
        self.pending_users: set[str] = set()


def _coalescer_for(service: Any) -> _RefreshCoalescer:
    coalescer = getattr(service, "_v041_refresh_coalescer", None)
    if not isinstance(coalescer, _RefreshCoalescer):
        coalescer = _RefreshCoalescer()
        try:
            setattr(service, "_v041_refresh_coalescer", coalescer)
        except Exception:  # noqa: BLE001 - a read-only service object still gets no coalescing
            pass
    return coalescer


def recipe_owns_lists(service: Any, *, now: datetime | None = None) -> bool:
    """True while the V-041 recipe is the active scoring and its first fill is complete.

    Then the recipe is the only writer of suggested_media and stremio_catalog_items: every
    trigger that would refresh suggestions or the Stremio catalog is routed here instead of
    the older writers, and makes no model calls. While the first fill is incomplete the old
    path keeps working.
    """
    settings = _settings_of(service)
    if _scoring_version(settings) != SCORING_VERSION:
        return False
    return bool(fill_status(service, now=now)["complete"])


def _coalesce_answer(username: str | None) -> dict[str, Any]:
    target = "all users" if not username else username
    return {
        "status": "coalesced",
        "summary": f"A V-041 list refresh is already running; {target} is covered by it.",
    }


async def refresh_lists_for(
    service: Any,
    *,
    username: str | None = None,
    usernames: list[str] | None = None,
    trigger: str = "manual",
    now: datetime | None = None,
    scorer: Callable[..., dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Single owner path for suggestion and Stremio refreshes while the recipe is active.

    Overlapping triggers collapse: a trigger for people already covered by the run in progress
    is answered at once without a second run, other people queue one follow-up pass, and a
    trigger for everyone is covered by an all-users run (or queues one). No model calls.
    """
    if usernames is not None:
        cleaned = sorted({str(name).strip() for name in usernames if str(name or "").strip()})
        requested: set[str] | None = set(cleaned) or None
    else:
        single = str(username or "").strip()
        requested = {single} if single else None

    coalescer = _coalescer_for(service)
    if coalescer.running:
        if requested is None:
            if coalescer.current_all or coalescer.pending_all:
                return _coalesce_answer(None)
            coalescer.pending_all = True
            return _coalesce_answer(None)
        if coalescer.current_all:
            return _coalesce_answer(username or ", ".join(sorted(requested)))
        if requested <= coalescer.current_users:
            return _coalesce_answer(username or ", ".join(sorted(requested)))
        if coalescer.pending_all:
            return _coalesce_answer(username or ", ".join(sorted(requested)))
        missing = requested - coalescer.pending_users - coalescer.current_users
        if not missing:
            return _coalesce_answer(username or ", ".join(sorted(requested)))
        coalescer.pending_users |= missing
        return _coalesce_answer(username or ", ".join(sorted(requested)))

    coalescer.running = True
    active_targets: list[str] | None = sorted(requested) if requested is not None else None
    active_trigger = trigger
    last_result: dict[str, Any] = {"status": "success"}
    try:
        while True:
            coalescer.current_all = active_targets is None
            coalescer.current_users = set(active_targets or [])
            last_result = await refresh_v041_lists(
                service,
                trigger=active_trigger,
                usernames=active_targets,
                now=now,
                scorer=scorer,
            )
            if coalescer.pending_all:
                coalescer.pending_all = False
                coalescer.pending_users = set()
                active_targets = None
                active_trigger = f"{trigger}+coalesced"
                continue
            if coalescer.pending_users:
                extra = sorted(coalescer.pending_users - coalescer.current_users)
                coalescer.pending_users = set()
                if extra:
                    active_targets = extra
                    active_trigger = f"{trigger}+coalesced"
                    continue
            break
        return last_result
    finally:
        coalescer.running = False
        coalescer.current_all = False
        coalescer.current_users = set()


def react_to_scoring_version_change(
    service: Any,
    runner: Any,
    previous_version: Any,
    new_version: Any,
) -> str:
    """Rebuild the lists right away when SCORING_VERSION is switched (BLOCKER 7).

    Switching to v041_recipe refreshes the lists with the recipe (and kicks the first fill if
    it is still pending, so the old path keeps working meanwhile). Switching back to baseline
    (or any non-recipe version) rebuilds suggestions and Stremio catalogs with today's path.
    """
    previous = str(previous_version or "baseline").strip().lower()
    current = str(new_version or "baseline").strip().lower()
    if previous == current:
        return ""
    if current == SCORING_VERSION:
        kicked = kickoff_fill_if_pending(service, runner)
        if kickoff_library_sync_if_empty(service, runner, source="settings_switch"):
            kicked = list(kicked) + ["library_sync"]
        started, _message = runner.launch_v041_lists(source="settings_switch")
        detail = "first fill started" if kicked else "first fill already complete"
        if started:
            return f"Switched to {SCORING_VERSION}: refreshing the lists with the V-041 recipe now ({detail})."
        return f"Switched to {SCORING_VERSION}: a V-041 list refresh is already running ({detail})."
    if previous == SCORING_VERSION:
        suggested_started, _ = runner.launch_suggested_for_you(None, source="settings_switch")
        stremio_started, _ = runner.launch_stremio_catalog(None, source="settings_switch")
        if suggested_started or stremio_started:
            return "Switched back to today's scoring: rebuilding suggestions and Stremio catalogs now."
        return "Switched back to today's scoring: a suggestion or Stremio refresh is already running."
    return ""


async def _usernames(service: Any, merged: dict[str, Any]) -> tuple[list[str], dict[str, str]]:
    """Jellyfin user names -> ids, unioned with users that have viewing events."""
    names: dict[str, str] = {}
    settings = _settings_of(service)
    if str(getattr(settings, "normalized_media_server_provider", "jellyfin")) == "jellyfin":
        try:
            client = service._jellyfin_client()
            for entry in await client.list_users():
                if isinstance(entry, dict) and str(entry.get("Name") or "").strip():
                    names[str(entry["Name"]).strip()] = str(entry.get("Id") or "").strip()
        except (ClientConfigError, ExternalServiceError):
            pass
    for name in (merged.get("users") or {}).keys():
        names.setdefault(str(name), "")
    return sorted(names), names


def _library_entry_map(service: Any) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    with service.session_scope() as session:
        titles = collect_library_titles(session)
    return titles, {entry["title_key"]: entry for entry in titles}


def _title_row(candidate: dict[str, Any], entry: dict[str, Any] | None) -> dict[str, Any]:
    entry = entry or {}
    return {
        "title": str(candidate.get("title") or entry.get("title") or "").strip(),
        "media_type": str(candidate.get("media_type") or entry.get("media_type") or "").strip(),
        "overview": str(entry.get("overview") or "").strip(),
        "year": entry.get("year"),
        "tmdb_id": entry.get("tmdb_id"),
        "tvdb_id": entry.get("tvdb_id"),
        "imdb_id": entry.get("imdb_id"),
        "genres": entry.get("genres") or [],
    }


async def refresh_v041_lists(
    service: Any,
    *,
    trigger: str = "manual",
    usernames: list[str] | None = None,
    now: datetime | None = None,
    scorer: Callable[..., dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Rebuild the Suggested For You and Stremio snapshots with the V-041 recipe (no model calls)."""
    settings = _settings_of(service)
    if _scoring_version(settings) != SCORING_VERSION:
        summary = "The V-041 recipe is not the active scoring version; lists were not refreshed."
        return {"status": "skipped", "summary": summary}
    score = scorer if scorer is not None else _default_scorer()
    if score is None:
        summary = "The V-041 recipe module is not available in this build; lists were not refreshed."
        return {"status": "skipped", "summary": summary}
    fill = fill_status(service, now=now)
    if not fill["complete"]:
        waiting_reasons: list[str] = []
        if fill.get("library_empty"):
            if not fill.get("library_sync_enabled"):
                waiting_reasons.append(
                    "Library Sync is turned off, so the library has no titles yet and the lists stay empty"
                )
            elif not fill.get("media_server_ready"):
                waiting_reasons.append(
                    "the media server is not configured yet, so the library has no titles yet"
                )
            else:
                waiting_reasons.append(
                    "the library has no titles yet (Library Sync has not finished)"
                )
        if fill["facts_pending"]:
            waiting_reasons.append(f"{fill['facts_pending']} library title(s) still need TMDb facts")
        if fill["details_pending"]:
            waiting_reasons.append(f"{fill['details_pending']} session(s) still need item details")
        if fill["import_pending"]:
            waiting_reasons.append("the Playback Reporting import is still catching up")
        if not waiting_reasons:
            waiting_reasons.append("the first fill has not completed")
        summary = (
            "V-041 lists wait for the first fill to finish: "
            + "; ".join(waiting_reasons)
            + "; today's lists stay in place until the fill is complete."
        )
        logger.info("V-041 list refresh deferred: %s", summary)
        return {"status": "waiting", "summary": summary, "fill": fill}

    current = now or datetime.utcnow()
    seasonal_damping = bool(getattr(settings, "seasonal_damping_enabled", False))
    with service.session_scope() as session:
        task = service._start_task(session, ENGINE)
    task_id = task.id
    detail: dict[str, Any] = {
        "trigger": trigger,
        "scoring_version": SCORING_VERSION,
        "seasonal_damping": seasonal_damping,
    }
    summary = ""
    status = "success"
    try:
        library_titles, library_by_key = _library_entry_map(service)
        facts = load_tmdb_facts(service)
        diagnostics: dict[str, Any] = {}
        requested_names: list[str] | None = None
        if usernames:
            requested_names = sorted({str(name).strip() for name in usernames if str(name or "").strip()}) or None
        # A refresh for one person reads only that person from Jellyfin (played history and
        # library access); everyone else's local sessions still feed household signals.
        merged = await build_merged_viewing(
            service,
            usernames=requested_names,
            history_usernames=requested_names,
            now=current,
            diagnostics=diagnostics,
        )
        names, user_ids = await _usernames(service, merged)
        if requested_names:
            names = [name for name in names if name in set(requested_names)] or requested_names
        access = await build_library_access(service, names, diagnostics=diagnostics)

        per_type_limit = max(1, int(getattr(settings, "suggestions_limit", 20) or 20))
        stremio_limit = max(1, int(getattr(settings, "stremio_catalog_limit", 40) or 40))
        stremio_enabled = bool(getattr(settings, "stremio_catalog_enabled", False))
        refreshed_users = 0
        stored_total = 0
        stremio_total = 0

        service._update_task(
            task_id,
            status="running",
            summary=f"Scoring {len(names)} profile(s) with the V-041 recipe.",
            progress_current=0,
            progress_total=len(names),
            current_label="",
            detail_payload=detail,
        )

        for index, name in enumerate(names):
            blocked = build_blocked_title_keys(service, name, library_titles)
            recipe_input = await build_recipe_input(
                service,
                name,
                now=current,
                merged=merged,
                library_titles=library_titles,
                tmdb_facts=facts,
                allowed_title_keys=access.get(name),
                blocked_title_keys=blocked,
            )
            score_kwargs: dict[str, Any] = {"username": name}
            if score is _default_scorer():
                # Reasons are assigned only after ranking, for the rows actually stored per list.
                score_kwargs["assign_reasons"] = False
            if seasonal_damping:
                # Only when the switch is on (default off): judge first with v041_recipe_seasonal.
                score_kwargs["damp_out_of_season"] = True
                score_kwargs["reference_ts"] = current.replace(tzinfo=timezone.utc).timestamp()
                score_kwargs["tz"] = getattr(settings, "timezone", None)
            result = score(recipe_input, **score_kwargs)
            candidates = [item for item in (result.get("titles") or []) if isinstance(item, dict)]
            has_reason_context = isinstance(result, dict) and isinstance(
                result.get("_reason_context"), dict
            )
            suggested_candidates = candidates
            suggestion_reasons: dict[str, str] = {}
            if has_reason_context:
                suggestion_keys = [
                    str(candidate.get("title_key") or "")
                    for candidate in _select_suggested_candidates(candidates, per_type_limit)
                ]
                suggestion_reasons = _assign_list_reasons(result, suggestion_keys)
                suggested_candidates = [
                    {
                        **candidate,
                        "reasons": (
                            [suggestion_reasons[key]]
                            if key in suggestion_reasons
                            else [
                                str(reason)
                                for reason in (candidate.get("reasons") or [])
                                if str(reason).strip()
                            ]
                        ),
                    }
                    for candidate in candidates
                    for key in [str(candidate.get("title_key") or "")]
                ]
            stored = _store_suggested_snapshot(
                service,
                username=name,
                jellyfin_user_id=user_ids.get(name, ""),
                candidates=suggested_candidates,
                library_by_key=library_by_key,
                per_type_limit=per_type_limit,
                now=current,
            )
            stored_total += stored
            if stremio_enabled:
                stremio_candidates = candidates
                if result.get("starter_list"):
                    on_demand_candidates = _starter_on_demand_candidates(
                        score,
                        recipe_input=recipe_input,
                        username=name,
                        library_by_key=library_by_key,
                    )
                    if on_demand_candidates:
                        stremio_candidates = on_demand_candidates
                if has_reason_context and stremio_candidates is candidates:
                    stremio_keys = [
                        str(candidate.get("title_key") or "")
                        for candidate in _select_stremio_candidates(
                            candidates,
                            library_by_key,
                            stremio_limit,
                        )
                    ]
                    stremio_reasons = _assign_list_reasons(
                        result,
                        stremio_keys,
                        shared_reasons=suggestion_reasons,
                    )
                    stremio_candidates = [
                        {
                            **candidate,
                            "reasons": (
                                [stremio_reasons[key]]
                                if key in stremio_reasons
                                else [
                                    str(reason)
                                    for reason in (candidate.get("reasons") or [])
                                    if str(reason).strip()
                                ]
                            ),
                        }
                        for candidate in candidates
                        for key in [str(candidate.get("title_key") or "")]
                    ]
                stremio_total += _store_stremio_snapshot(
                    service,
                    username=name,
                    candidates=stremio_candidates,
                    library_by_key=library_by_key,
                    limit=stremio_limit,
                    now=current,
                )
            refreshed_users += 1
            service._update_task(
                task_id,
                status="running",
                progress_current=index + 1,
                progress_total=len(names),
                current_label=name[:120],
                summary=f"Refreshed {refreshed_users} profile(s); {stored_total} suggestion row(s).",
                detail_payload=detail,
            )

        detail.update(
            {
                "users": refreshed_users,
                "suggested_rows": stored_total,
                "stremio_rows": stremio_total,
                "diagnostics": diagnostics,
            }
        )
        summary = (
            f"V-041 lists refreshed for {refreshed_users} profile(s): {stored_total} suggestion row(s)"
            + (f", {stremio_total} Stremio row(s)" if stremio_enabled else "")
            + " (no model calls)."
        )
        service._update_task(
            task_id,
            status="success",
            summary=summary,
            progress_current=refreshed_users,
            progress_total=len(names),
            current_label="",
            detail_payload=detail,
            finished=True,
        )
    except Exception as exc:  # noqa: BLE001 - the task row must record the failure
        summary = f"V-041 list refresh failed: {str(exc)[:300]}"
        logger.exception("V-041 list refresh failed")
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


def _starter_on_demand_candidates(
    score: Callable[..., dict[str, Any]],
    *,
    recipe_input: dict[str, Any],
    username: str,
    library_by_key: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    """Starter Stremio picks: rank only the on-demand library titles for this person.

    Starter suggestion picks are mostly owned library titles, which Stremio cannot stream, so
    the starter Stremio catalog is filled from the on-demand titles with the same starter
    ranking (household favorites within limits, popularity, quality) and exclusions.
    """
    on_demand_keys = [
        str(key)
        for key, entry in sorted(library_by_key.items())
        if isinstance(entry, dict) and bool(entry.get("on_demand"))
    ]
    if not on_demand_keys:
        return []
    on_demand_set = set(on_demand_keys)

    def _filtered(result: Any) -> list[dict[str, Any]]:
        if not isinstance(result, dict):
            return []
        return [
            item
            for item in (result.get("titles") or [])
            if isinstance(item, dict) and str(item.get("title_key") or "") in on_demand_set
        ]

    try:
        candidates = _filtered(
            score(
                recipe_input,
                username=username,
                candidate_title_keys=on_demand_keys,
            )
        )
    except TypeError:
        candidates = []
    if candidates:
        return candidates

    # Injected scorers may not accept the candidate list; fall back to the real recipe for
    # the on-demand starter fill so production and tests still get a full streamable catalog.
    default_score = _default_scorer()
    if default_score is not None and default_score is not score:
        try:
            return _filtered(
                default_score(
                    recipe_input,
                    username=username,
                    candidate_title_keys=on_demand_keys,
                )
            )
        except Exception:  # noqa: BLE001 - a broken fallback must not break the other lists
            return []
    return []


def _assign_list_reasons(
    result: dict[str, Any],
    title_keys: list[str],
    *,
    shared_reasons: dict[str, str] | None = None,
) -> dict[str, str]:
    """Assign code-made reasons for one stored list after ranking (no model calls)."""
    try:
        from app.core.v041_scoring import assign_list_reasons
    except Exception:  # noqa: BLE001 - optional recipe module on data-only branches
        return {}
    return assign_list_reasons(result, title_keys, shared_reasons=shared_reasons)


def _select_suggested_candidates(
    candidates: list[dict[str, Any]],
    per_type_limit: int,
) -> list[dict[str, Any]]:
    kept: dict[str, list[dict[str, Any]]] = {"movie": [], "tv": []}
    for candidate in sorted(candidates, key=lambda item: (int(item.get("rank") or 0), str(item.get("title_key") or ""))):
        media_type = str(candidate.get("media_type") or "").strip().lower()
        if media_type not in kept:
            continue
        if len(kept[media_type]) >= per_type_limit:
            continue
        kept[media_type].append(candidate)
    return [candidate for media_type in ("movie", "tv") for candidate in kept[media_type]]


def _select_stremio_candidates(
    candidates: list[dict[str, Any]],
    library_by_key: dict[str, dict[str, Any]],
    limit: int,
) -> list[dict[str, Any]]:
    selected: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for candidate in sorted(candidates, key=lambda item: (int(item.get("rank") or 0), str(item.get("title_key") or ""))):
        if len(selected) >= limit:
            break
        title_key = str(candidate.get("title_key") or "")
        entry = library_by_key.get(title_key) or {}
        if not entry.get("on_demand"):
            continue
        imdb_id = str(entry.get("imdb_id") or "").strip()
        media_type = str(candidate.get("media_type") or "").strip().lower()
        stremio_type = STREMIO_TYPE_BY_MEDIA.get(media_type)
        title = str(candidate.get("title") or entry.get("title") or "").strip()
        if not imdb_id or not stremio_type or not title:
            continue
        if (stremio_type, imdb_id) in seen:
            continue
        seen.add((stremio_type, imdb_id))
        selected.append(candidate)
    return selected


def _store_suggested_snapshot(
    service: Any,
    *,
    username: str,
    jellyfin_user_id: str,
    candidates: list[dict[str, Any]],
    library_by_key: dict[str, dict[str, Any]],
    per_type_limit: int,
    now: datetime,
) -> int:
    kept = _select_suggested_candidates(candidates, per_type_limit)

    rows: list[SuggestedMedia] = []
    impression_entries: list[dict[str, Any]] = []
    for candidate in kept:
        title_key = str(candidate.get("title_key") or "")
        entry = library_by_key.get(title_key) or {}
        row = _title_row(candidate, entry)
        reasons = [str(reason) for reason in (candidate.get("reasons") or []) if str(reason).strip()]
        media_type = str(candidate.get("media_type") or "").strip().lower()
        # Rank is stored per media type, matching the previous media_type loop.
        position = 1 + sum(
            1 for existing in rows if str(existing.media_type) == media_type
        )
        rows.append(
            SuggestedMedia(
                jellyfin_user_id=jellyfin_user_id,
                username=username,
                rank=position,
                media_type=media_type,
                title=row["title"] or "Unknown",
                overview=row["overview"],
                production_year=row["year"],
                score=float(candidate.get("score") or 0.0),
                reasoning="; ".join(reasons[:3]) or "Available in your library",
                state="available",
                tmdb_id=row["tmdb_id"],
                tvdb_id=row["tvdb_id"],
                imdb_id=row["imdb_id"],
                payload_json=json.dumps(
                    {
                        "title_key": title_key,
                        "scoring_version": SCORING_VERSION,
                        "recipe": candidate,
                    },
                    ensure_ascii=True,
                ),
            )
        )
        impression_entries.append(
            {
                "media_type": media_type,
                "title": row["title"] or "Unknown",
                "tmdb_id": row["tmdb_id"],
                "imdb_id": row["imdb_id"] or "",
                "rank": position,
            }
        )
    with service.session_scope() as session:
        session.execute(delete(SuggestedMedia).where(SuggestedMedia.username == username))
        session.add_all(rows)
        session.commit()
    if impression_entries:
        try:
            for media_type in ("movie", "tv"):
                entries = [entry for entry in impression_entries if entry["media_type"] == media_type]
                if entries:
                    viewing_record.record_list_impressions(
                        service,
                        username,
                        f"suggested_{'movies' if media_type == 'movie' else 'shows'}",
                        entries,
                        shown_at=now,
                        scoring_version=SCORING_VERSION,
                    )
        except Exception:  # noqa: BLE001 - impression recording must never break a list rebuild
            logger.exception("Could not record V-041 suggestion impressions for %s", username)
    return len(rows)


def _store_stremio_snapshot(
    service: Any,
    *,
    username: str,
    candidates: list[dict[str, Any]],
    library_by_key: dict[str, dict[str, Any]],
    limit: int,
    now: datetime,
) -> int:
    rows: list[StremioCatalogItem] = []
    for candidate in _select_stremio_candidates(candidates, library_by_key, limit):
        title_key = str(candidate.get("title_key") or "")
        entry = library_by_key.get(title_key) or {}
        # Stremio/Gelato catalogs only list titles that can be streamed: on-demand library rows.
        imdb_id = str(entry.get("imdb_id") or "").strip()
        media_type = str(candidate.get("media_type") or "").strip().lower()
        stremio_type = STREMIO_TYPE_BY_MEDIA.get(media_type)
        title = str(candidate.get("title") or entry.get("title") or "").strip()
        reasons = [str(reason) for reason in (candidate.get("reasons") or []) if str(reason).strip()]
        genres = [str(genre) for genre in (entry.get("genres") or []) if str(genre).strip()]
        rows.append(
            StremioCatalogItem(
                created_at=now,
                updated_at=now,
                username=username,
                rank=len(rows) + 1,
                stremio_type=stremio_type,
                media_type=media_type,
                imdb_id=imdb_id,
                tmdb_id=entry.get("tmdb_id"),
                title=title,
                overview=str(entry.get("overview") or "").strip(),
                year=entry.get("year"),
                rating=None,
                confidence=float(candidate.get("score") or 0.0),
                poster_url="",
                genres=",".join(genres[:6]),
                sources="v041_recipe",
                payload_json=json.dumps(
                    {
                        "title_key": title_key,
                        "scoring_version": SCORING_VERSION,
                        "rank": candidate.get("rank"),
                        "reason": "; ".join(reasons[:3]) or "Available in your library",
                    },
                    ensure_ascii=True,
                ),
            )
        )
    with service.session_scope() as session:
        session.execute(delete(StremioCatalogItem).where(StremioCatalogItem.username == username))
        session.add_all(rows)
        session.commit()
    if rows:
        try:
            viewing_record.record_stremio_impressions(
                service, username, rows, scoring_version=SCORING_VERSION
            )
        except Exception:  # noqa: BLE001 - impression recording must never break a list rebuild
            logger.exception("Could not record V-041 Stremio impressions for %s", username)
    return len(rows)


def _v041_key_for_impression(impression: ListImpression) -> str:
    """Map a part-1 impression key (tmdb:<id> / name:<type>:<slug>) to a V-041 title key."""
    key = str(impression.title_key or "")
    media_type = str(impression.media_type or "").strip().lower() or "movie"
    if key.startswith("tmdb:"):
        return v041_title_key(media_type, key.split(":", 1)[1], None)
    if key.startswith("name:"):
        parts = key.split(":", 2)
        slug = parts[2] if len(parts) == 3 else ""
        return f"{media_type}:slug:{slug}"
    return key


def build_list_feedback(service: Any) -> dict[str, Any]:
    """How many started titles had been on a shown list before (real use feedback)."""
    with service.session_scope() as session:
        library = _LibraryIndex(_library_rows(session))
        rows = list(
            session.scalars(
                select(PlaybackSession).where(
                    PlaybackSession.kind.in_(("movie", "episode")),
                    PlaybackSession.is_invalid.is_(False),
                    PlaybackSession.is_tiny.is_(False),
                    PlaybackSession.is_autoplay.is_(False),
                )
            )
        )
        impressions = list(session.scalars(select(ListImpression)))

    started: set[tuple[str, str]] = set()
    for row in rows:
        person = str(row.username or "").strip()
        if not person:
            continue
        if row.kind == "episode":
            title_key = library.episode_title_key(row.series_id, row.series_name)
            if title_key is None:
                # Unresolved episode: never count it as its own started title.
                continue
        else:
            title_key = library.title_key("movie", row.item_id, row.title)
        started.add((person, title_key))

    by_version: dict[str, int] = {}
    for impression in impressions:
        version = str(getattr(impression, "scoring_version", "") or "") or "unknown"
        by_version[version] = by_version.get(version, 0) + 1
    shown_before_start = {
        (impression.username, _v041_key_for_impression(impression))
        for impression in impressions
        if impression.played_at is not None
    }
    started_after_shown = len(started & shown_before_start)
    live_events = sum(
        1
        for impression in impressions
        if impression.played_at is not None
        and (impression.username, _v041_key_for_impression(impression)) in started
    )
    total = len(started)
    return {
        "started_titles": total,
        "started_after_list": started_after_shown,
        "share_after_list": round(started_after_shown / total, 3) if total else None,
        "impressions": len(impressions),
        "impressions_played": live_events,
        "by_scoring_version": by_version,
    }


def build_snapshot(service: Any) -> dict[str, Any]:
    settings = _settings_of(service)
    scoring_version = _scoring_version(settings)
    return {
        "scoring_version": scoring_version,
        "active": scoring_version == SCORING_VERSION,
        "seasonal_damping_enabled": bool(getattr(settings, "seasonal_damping_enabled", False)),
        "recipe_available": _default_scorer() is not None,
        "fill": fill_status(service),
        "list_feedback": build_list_feedback(service),
        "task": service.get_task_snapshot(ENGINE),
    }


__all__ = [
    "ENGINE",
    "SCORING_VERSION",
    "build_list_feedback",
    "build_snapshot",
    "fill_status",
    "kickoff_fill_if_pending",
    "kickoff_library_sync_if_empty",
    "kickoff_viewing_record_if_import_pending",
    "library_sync_needed",
    "react_to_scoring_version_change",
    "recipe_owns_lists",
    "refresh_lists_for",
    "refresh_v041_lists",
    "v041_title_key",
]
