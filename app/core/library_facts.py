"""V-041 library facts: background TMDb facts for the whole library.

Fetches keywords, credits (top 8 cast, directors, writers, creators), the collection and TMDb
recommendation lists for every library title, caches them in Vanguarr's local SQLite database
in the agreed consumed-data contract shape (`.fleet/briefs/V-041-interface.md` section 4),
refreshes them slowly (every 180 days, TMDb's caching limit) and resolves IMDb-only titles
through TMDb's /find endpoint. Facts never leave the local data dir and are never committed or
bundled; without TMDb the facts stay empty and scoring falls back to library genres/overview.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta
from typing import Any, Iterable

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.api.base import ExternalServiceError
from app.core.models import LibraryFact, LibraryMedia
from app.core.v041_contract import (
    FACTS_SCHEMA,
    v041_normalize_media_type,
    v041_slug,
    v041_timestamp,
    v041_title_key,
)

logger = logging.getLogger("vanguarr.library_facts")

ENGINE = "library_facts"
ENGINE_LABEL = "Library Facts"

REFRESH_DAYS = 180
MISSING_REFRESH_DAYS = 30
RETRY_AFTER_HOURS = 6
MAX_ATTEMPTS = 3
# First fill runs to completion in one paced background pass (limit may still be passed to bound
# a run explicitly). Daily runs only see titles that became due since, so they finish quickly.
FETCH_PAUSE_SECONDS = 0.1
PROGRESS_UPDATE_EVERY = 25
KEYWORD_LIMIT = 12
CAST_LIMIT = 8
RECOMMENDATION_LIMIT = 20
DIRECTOR_JOBS = {"director"}
WRITER_JOBS = {"writer", "screenplay", "story"}


def _settings_of(service: Any) -> Any:
    settings = service.settings
    if hasattr(settings, "snapshot"):
        return settings.snapshot()
    return settings


def _tmdb_enabled(tmdb: Any) -> bool:
    try:
        return bool(tmdb is not None and getattr(tmdb, "enabled", False))
    except Exception:  # noqa: BLE001 - a broken settings object must not crash the job
        return False


# ---------------------------------------------------------------------------
# Contract section 4: normalising a TMDb payload into facts


def _dedupe_strings(values: Iterable[Any], *, limit: int | None = None) -> list[str]:
    cleaned: list[str] = []
    seen: set[str] = set()
    for raw in values:
        value = " ".join(str(raw or "").split())
        if not value:
            continue
        key = value.casefold()
        if key in seen:
            continue
        seen.add(key)
        cleaned.append(value)
        if limit is not None and len(cleaned) >= limit:
            break
    return cleaned


def _crew_jobs(entry: dict[str, Any]) -> set[str]:
    jobs: set[str] = set()
    if isinstance(entry.get("jobs"), list):
        for job in entry["jobs"]:
            if isinstance(job, dict) and job.get("job"):
                jobs.add(str(job["job"]).strip().casefold())
    if entry.get("job"):
        jobs.add(str(entry["job"]).strip().casefold())
    return jobs


def normalize_tmdb_facts(
    media_type: str,
    tmdb_id: int,
    payload: dict[str, Any],
    *,
    fallback_overview: str = "",
) -> dict[str, Any]:
    """Build the contract section-4 facts dict from a TMDb details payload."""
    kind = v041_normalize_media_type(media_type) or "movie"
    item = payload if isinstance(payload, dict) else {}

    keywords_payload = item.get("keywords")
    if isinstance(keywords_payload, dict):
        keyword_items = keywords_payload.get("keywords") or keywords_payload.get("results") or []
    elif isinstance(keywords_payload, list):
        keyword_items = keywords_payload
    else:
        keyword_items = []
    keywords = _dedupe_strings(
        [entry.get("name") for entry in keyword_items if isinstance(entry, dict)],
        limit=KEYWORD_LIMIT,
    )

    genres = _dedupe_strings(
        [entry.get("name") for entry in item.get("genres", []) if isinstance(entry, dict)]
    )

    credits = item.get("aggregate_credits" if kind == "tv" else "credits")
    credits = credits if isinstance(credits, dict) else {}
    cast_entries = credits.get("cast") if isinstance(credits.get("cast"), list) else []
    cast_top8 = _dedupe_strings(
        [entry.get("name") for entry in cast_entries[:CAST_LIMIT] if isinstance(entry, dict)],
        limit=CAST_LIMIT,
    )
    crew_entries = credits.get("crew") if isinstance(credits.get("crew"), list) else []

    directors: list[str] = []
    writers: list[str] = []
    creators: list[str] = []
    if kind == "movie":
        directors = _dedupe_strings(
            [
                entry.get("name")
                for entry in crew_entries
                if isinstance(entry, dict) and _crew_jobs(entry) & DIRECTOR_JOBS
            ]
        )
        writers = _dedupe_strings(
            [
                entry.get("name")
                for entry in crew_entries
                if isinstance(entry, dict) and _crew_jobs(entry) & WRITER_JOBS
            ]
        )
    else:
        creators = _dedupe_strings(
            [
                entry.get("name")
                for entry in item.get("created_by", [])
                if isinstance(entry, dict)
            ]
        )
        writers = _dedupe_strings(
            [
                entry.get("name")
                for entry in crew_entries
                if isinstance(entry, dict) and "writer" in _crew_jobs(entry)
            ]
        )
    creators_value = creators

    collection = item.get("belongs_to_collection")
    collection = collection if isinstance(collection, dict) else {}
    collection_id: int | None = None
    try:
        collection_id = int(collection.get("id") or 0) or None
    except (TypeError, ValueError):
        collection_id = None
    collection_name = str(collection.get("name") or "").strip() or None

    rec_payload = item.get("recommendations")
    rec_items = rec_payload.get("results") if isinstance(rec_payload, dict) else None
    recommendations: list[int] = []
    seen_recs: set[int] = set()
    for entry in rec_items if isinstance(rec_items, list) else []:
        if not isinstance(entry, dict):
            continue
        entry_type = str(entry.get("media_type") or kind).strip().casefold()
        if entry_type and entry_type != kind:
            continue
        try:
            rec_id = int(entry.get("id") or 0)
        except (TypeError, ValueError):
            rec_id = 0
        if rec_id <= 0 or rec_id == int(tmdb_id) or rec_id in seen_recs:
            continue
        seen_recs.add(rec_id)
        recommendations.append(rec_id)
        if len(recommendations) >= RECOMMENDATION_LIMIT:
            break

    try:
        vote_count = int(item.get("vote_count") or 0)
    except (TypeError, ValueError):
        vote_count = 0
    raw_average = item.get("vote_average")
    try:
        vote_average = float(raw_average) if raw_average not in (None, "") else None
    except (TypeError, ValueError):
        vote_average = None

    overview = str(item.get("overview") or "").strip() or str(fallback_overview or "").strip()

    certifications = _extract_certifications(kind, item)

    return {
        "schema": FACTS_SCHEMA,
        "title_key": v041_title_key(kind, tmdb_id),
        "tmdb_id": int(tmdb_id),
        "media_type": kind,
        "keywords": keywords,
        "genres": genres,
        "cast_top8": cast_top8,
        "directors": directors,
        "writers": writers,
        "creators": creators_value,
        "collection_id": collection_id,
        "collection_name": collection_name,
        "recommendations": recommendations,
        "vote_count": vote_count,
        "vote_average": vote_average,
        "overview": overview,
        "certifications": certifications,
    }


def _extract_certifications(kind: str, item: dict[str, Any]) -> dict[str, str]:
    """TMDb age certification per country (upper-case code -> rating string).

    Movies come from release_dates (first non-empty certification per country), shows from
    content_ratings. Stored with the facts so parental limits can rate titles Jellyfin has
    no OfficialRating for.
    """
    certifications: dict[str, str] = {}
    if kind == "movie":
        block = item.get("release_dates")
        results = block.get("results") if isinstance(block, dict) else None
        for entry in results if isinstance(results, list) else []:
            if not isinstance(entry, dict):
                continue
            country = str(entry.get("iso_3166_1") or "").strip().upper()
            if not country or country in certifications:
                continue
            releases = entry.get("release_dates") if isinstance(entry.get("release_dates"), list) else []
            for release in releases:
                if not isinstance(release, dict):
                    continue
                rating = str(release.get("certification") or "").strip()
                if rating:
                    certifications[country] = rating
                    break
    else:
        block = item.get("content_ratings")
        results = block.get("results") if isinstance(block, dict) else None
        for entry in results if isinstance(results, list) else []:
            if not isinstance(entry, dict):
                continue
            country = str(entry.get("iso_3166_1") or "").strip().upper()
            rating = str(entry.get("rating") or "").strip()
            if country and rating and country not in certifications:
                certifications[country] = rating
    return certifications


# ---------------------------------------------------------------------------
# Contract section 2: library titles (candidates + fields scoring/judge need)


def _payload_extras(payload_json: Any) -> dict[str, Any]:
    try:
        payload = json.loads(payload_json) if isinstance(payload_json, str) else {}
    except (TypeError, ValueError):
        payload = {}
    return payload if isinstance(payload, dict) else {}


def _parse_iso_utc(value: Any) -> datetime | None:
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


def _json_list(value: Any) -> list[str]:
    try:
        items = json.loads(value) if isinstance(value, str) else value
    except (TypeError, ValueError):
        items = []
    if not isinstance(items, list):
        return []
    return [str(item).strip() for item in items if str(item or "").strip()]


def _library_title_entry(row: LibraryMedia) -> dict[str, Any]:
    media_type = v041_normalize_media_type(row.media_type) or "movie"
    extras = _payload_extras(row.payload_json)
    ticks = extras.get("RunTimeTicks")
    runtime_seconds = int(ticks // 10_000_000) if isinstance(ticks, (int, float)) and ticks > 0 else None
    added_at = _parse_iso_utc(extras.get("DateCreated"))
    official_rating = str(extras.get("OfficialRating") or "").strip() or None
    tmdb_id = int(row.tmdb_id) if row.tmdb_id else None
    imdb_id = str(row.imdb_id or "").strip() or None
    entry: dict[str, Any] = {
        "title_key": v041_title_key(media_type, tmdb_id, row.title),
        "media_type": media_type,
        "tmdb_id": tmdb_id,
        "imdb_id": imdb_id,
        "tvdb_id": int(row.tvdb_id) if row.tvdb_id else None,
        "jellyfin_item_id": str(row.media_server_id or "").strip() or None,
        "series_id": str(row.media_server_id or "").strip() if media_type == "tv" else None,
        "title": str(row.title or "").strip(),
        "year": int(row.production_year) if row.production_year else None,
        "overview": str(row.overview or ""),
        "genres": _json_list(row.genres_json),
        "runtime_seconds": runtime_seconds,
        "community_rating": float(row.community_rating) if row.community_rating is not None else None,
        "official_rating": official_rating,
        "library_added_at": v041_timestamp(added_at),
        "available": str(row.state or "") == "available",
        "on_demand": bool(row.on_demand),
    }
    return entry


def _merge_title_entry(existing: dict[str, Any], incoming: dict[str, Any]) -> None:
    for key, value in incoming.items():
        if key in {"title_key", "media_type"}:
            continue
        current = existing.get(key)
        if key == "overview":
            if len(str(value or "")) > len(str(current or "")):
                existing[key] = value
            continue
        if key == "genres":
            merged = _dedupe_strings([*(current or []), *(value or [])])
            existing[key] = merged
            continue
        if key == "library_added_at":
            if value and (not current or str(value) < str(current)):
                existing[key] = value
            continue
        if key == "available":
            existing[key] = bool(current) or bool(value)
            continue
        if current in (None, "", False) and value not in (None, "", False):
            existing[key] = value


def collect_library_titles(session: Session) -> list[dict[str, Any]]:
    """Contract section 2: one entry per library title, deduplicated by title_key."""
    rows = session.scalars(
        select(LibraryMedia).order_by(LibraryMedia.media_type.asc(), LibraryMedia.sort_title.asc(), LibraryMedia.media_server_id.asc())
    )
    by_key: dict[str, dict[str, Any]] = {}
    for row in rows:
        if v041_normalize_media_type(row.media_type) not in {"movie", "tv"}:
            continue
        entry = _library_title_entry(row)
        existing = by_key.get(entry["title_key"])
        if existing is None:
            by_key[entry["title_key"]] = entry
        else:
            _merge_title_entry(existing, entry)
    return sorted(
        by_key.values(),
        key=lambda item: (item["media_type"], str(item.get("title") or "").casefold(), item["title_key"]),
    )


# ---------------------------------------------------------------------------
# Due computation + background fetch


def _facts_need_certifications_refresh(fact: LibraryFact) -> bool:
    """Facts stored before certifications were requested refresh once."""
    try:
        payload = json.loads(fact.facts_json or "{}")
    except (TypeError, ValueError):
        return True
    return not (isinstance(payload, dict) and "certifications" in payload)


def _due_title(t: dict[str, Any], fact: LibraryFact | None, now: datetime) -> bool:
    if fact is not None:
        if fact.status == "ok":
            if _facts_need_certifications_refresh(fact):
                return True
            return fact.refresh_after is None or fact.refresh_after <= now
        if fact.status == "missing":
            return fact.refresh_after is None or fact.refresh_after <= now
        # failed: retry while attempts remain; after MAX_ATTEMPTS the title stops being due
        if int(fact.attempts or 0) >= MAX_ATTEMPTS:
            return False
        return fact.refresh_after is None or fact.refresh_after <= now
    if t.get("tmdb_id"):
        return True
    if str(t.get("imdb_id") or "").strip().lower().startswith("tt"):
        return True
    return False


def _due_titles(
    library_titles: list[dict[str, Any]],
    facts: dict[str, LibraryFact],
    now: datetime,
) -> list[dict[str, Any]]:
    due: list[dict[str, Any]] = []
    for entry in library_titles:
        if not entry.get("available"):
            continue
        if _due_title(entry, facts.get(entry["title_key"]), now):
            due.append(entry)
    return due


def load_tmdb_facts(service: Any, title_keys: Iterable[str] | None = None) -> dict[str, dict[str, Any]]:
    """The cached facts for scoring/judge: title_key -> contract section-4 dict (ok rows only)."""
    wanted = {str(key) for key in (title_keys or []) if str(key or "").strip()} or None
    with service.session_scope() as session:
        stmt = select(LibraryFact).where(LibraryFact.status == "ok")
        if wanted is not None:
            stmt = stmt.where(LibraryFact.title_key.in_(sorted(wanted)))
        facts: dict[str, dict[str, Any]] = {}
        for row in session.scalars(stmt):
            try:
                payload = json.loads(row.facts_json or "{}")
            except (TypeError, ValueError):
                continue
            if isinstance(payload, dict):
                facts[row.title_key] = payload
    return facts


def _upsert_fact(
    service: Any,
    *,
    title_key: str,
    media_type: str,
    tmdb_id: int | None,
    imdb_id: str,
    status: str,
    facts: dict[str, Any] | None,
    now: datetime,
    refresh_after: datetime,
    attempts: int = 0,
    last_error: str | None = None,
) -> None:
    with service.session_scope() as session:
        row = session.scalar(select(LibraryFact).where(LibraryFact.title_key == title_key))
        if row is None:
            row = LibraryFact(title_key=title_key)
            session.add(row)
        row.media_type = media_type
        row.tmdb_id = tmdb_id
        row.imdb_id = imdb_id
        row.status = status
        if facts is not None:
            row.facts_json = json.dumps(facts, sort_keys=True, ensure_ascii=True)
            row.fetched_at = now
        row.refresh_after = refresh_after
        row.attempts = int(attempts)
        row.last_error = last_error


def _is_not_found(exc: Exception) -> bool:
    text = str(exc)
    return "HTTP 404" in text or "HTTP 400" in text or "HTTP 422" in text


async def run_library_facts(
    service: Any,
    *,
    trigger_source: str = "manual",
    now: datetime | None = None,
    limit: int | None = None,
    sleep: Any = None,
) -> dict[str, Any]:
    """One background pass: fetch/refresh TMDb facts for due library titles."""
    import asyncio

    settings = _settings_of(service)
    if not bool(getattr(settings, "library_facts_enabled", False)):
        summary = "Library Facts is off; nothing was fetched from TMDb."
        logger.info("Library Facts skipped: %s", summary)
        return {"status": "disabled", "summary": summary}
    tmdb = getattr(service, "tmdb", None)
    if not _tmdb_enabled(tmdb):
        summary = "TMDb is not configured; library facts stay empty and scoring falls back to library genres and overviews."
        logger.info("Library Facts skipped: %s", summary)
        return {"status": "skipped", "summary": summary}

    current = now or datetime.utcnow()
    pause_sleep = sleep or asyncio.sleep
    max_fetches = max(1, int(limit)) if limit is not None else None

    with service.session_scope() as session:
        task = service._start_task(session, ENGINE)
    task_id = task.id
    detail: dict[str, Any] = {"trigger": trigger_source}
    counts = {"fetched": 0, "resolved": 0, "missing": 0, "failed": 0, "seen": 0, "calls": 0}
    status = "success"
    summary = ""

    try:
        with service.session_scope() as session:
            library_titles = collect_library_titles(session)
            facts_rows = {
                row.title_key: row
                for row in session.scalars(select(LibraryFact))
            }
            due = _due_titles(library_titles, facts_rows, current)

        total_due = len(due)
        planned = due[:max_fetches] if max_fetches is not None else due
        service._update_task(
            task_id,
            status="running",
            summary=f"Fetching TMDb facts for {len(planned)} of {total_due} due title(s).",
            progress_current=0,
            progress_total=len(planned),
            current_label="",
            detail_payload={"due": total_due, **counts},
        )

        def report_progress(index: int) -> None:
            if (index + 1) % PROGRESS_UPDATE_EVERY and index + 1 != len(planned):
                return
            service._update_task(
                task_id,
                progress_current=index + 1,
                progress_total=len(planned),
                current_label="",
                summary=f"{counts['fetched']} fetched, {counts['missing']} missing, {counts['failed']} failed.",
                detail_payload={"due": total_due, **counts},
            )

        consecutive_outages = 0
        for index, entry in enumerate(planned):
            media_type = entry["media_type"]
            title_key = entry["title_key"]
            tmdb_id = entry.get("tmdb_id")
            imdb_id = str(entry.get("imdb_id") or "").strip().lower()
            counts["seen"] += 1

            if not tmdb_id and imdb_id.startswith("tt"):
                try:
                    counts["calls"] += 1
                    resolved = await tmdb.find_tmdb_id_by_imdb(imdb_id, media_type)
                except ExternalServiceError as exc:
                    if _is_not_found(exc):
                        resolved = None
                    else:
                        consecutive_outages += 1
                        counts["failed"] += 1
                        _upsert_fact(
                            service,
                            title_key=title_key,
                            media_type=media_type,
                            tmdb_id=None,
                            imdb_id=imdb_id,
                            status="failed",
                            facts=None,
                            now=current,
                            refresh_after=current + timedelta(hours=RETRY_AFTER_HOURS),
                            attempts=int((facts_rows.get(title_key).attempts if facts_rows.get(title_key) else 0) or 0) + 1,
                            last_error=str(exc)[:500],
                        )
                        if consecutive_outages >= 3:
                            status = "paused"
                            summary = "Library Facts paused: TMDb is not reachable right now."
                            break
                        continue
                consecutive_outages = 0
                if resolved:
                    tmdb_id = int(resolved)
                    counts["resolved"] += 1
                    with service.session_scope() as session:
                        item_ids = [
                            str(entry.get("jellyfin_item_id") or "").strip()
                        ] if entry.get("jellyfin_item_id") else []
                        if item_ids:
                            for row in session.scalars(
                                select(LibraryMedia).where(
                                    LibraryMedia.media_server_id.in_(item_ids),
                                    LibraryMedia.tmdb_id.is_(None),
                                )
                            ):
                                row.tmdb_id = tmdb_id
                    new_key = v041_title_key(media_type, tmdb_id)
                    if new_key != title_key:
                        with service.session_scope() as session:
                            stale = session.scalar(
                                select(LibraryFact).where(LibraryFact.title_key == title_key)
                            )
                            if stale is not None:
                                session.delete(stale)
                    title_key = new_key
                else:
                    counts["missing"] += 1
                    _upsert_fact(
                        service,
                        title_key=title_key,
                        media_type=media_type,
                        tmdb_id=None,
                        imdb_id=imdb_id,
                        status="missing",
                        facts=None,
                        now=current,
                        refresh_after=current + timedelta(days=MISSING_REFRESH_DAYS),
                        last_error=f"TMDb /find returned no {media_type} match for {imdb_id}.",
                    )
                    report_progress(index)
                    if index + 1 < len(planned):
                        await pause_sleep(FETCH_PAUSE_SECONDS)
                    continue

            if not tmdb_id:
                report_progress(index)
                continue

            try:
                counts["calls"] += 1
                payload = await tmdb.get_facts_payload(media_type, int(tmdb_id))
            except ExternalServiceError as exc:
                if _is_not_found(exc):
                    counts["missing"] += 1
                    _upsert_fact(
                        service,
                        title_key=title_key,
                        media_type=media_type,
                        tmdb_id=int(tmdb_id),
                        imdb_id=imdb_id,
                        status="missing",
                        facts=None,
                        now=current,
                        refresh_after=current + timedelta(days=MISSING_REFRESH_DAYS),
                        last_error=str(exc)[:500],
                    )
                    consecutive_outages = 0
                    continue
                consecutive_outages += 1
                counts["failed"] += 1
                previous = facts_rows.get(title_key)
                has_ok = previous is not None and previous.status == "ok"
                _upsert_fact(
                    service,
                    title_key=title_key,
                    media_type=media_type,
                    tmdb_id=int(tmdb_id),
                    imdb_id=imdb_id,
                    status="ok" if has_ok else "failed",
                    facts=None,
                    now=current,
                    refresh_after=current + timedelta(hours=RETRY_AFTER_HOURS),
                    attempts=int((previous.attempts if previous else 0) or 0) + 1,
                    last_error=str(exc)[:500],
                )
                if consecutive_outages >= 3:
                    status = "paused"
                    summary = "Library Facts paused: TMDb is not reachable right now."
                    break
                continue

            consecutive_outages = 0
            if not payload:
                counts["missing"] += 1
                _upsert_fact(
                    service,
                    title_key=title_key,
                    media_type=media_type,
                    tmdb_id=int(tmdb_id),
                    imdb_id=imdb_id,
                    status="missing",
                    facts=None,
                    now=current,
                    refresh_after=current + timedelta(days=MISSING_REFRESH_DAYS),
                    last_error="TMDb returned no title details.",
                )
            else:
                facts = normalize_tmdb_facts(
                    media_type,
                    int(tmdb_id),
                    payload,
                    fallback_overview=str(entry.get("overview") or ""),
                )
                facts["title_key"] = title_key
                counts["fetched"] += 1
                _upsert_fact(
                    service,
                    title_key=title_key,
                    media_type=media_type,
                    tmdb_id=int(tmdb_id),
                    imdb_id=imdb_id,
                    status="ok",
                    facts=facts,
                    now=current,
                    refresh_after=current + timedelta(days=REFRESH_DAYS),
                    attempts=0,
                    last_error=None,
                )
            report_progress(index)
            if index + 1 < len(planned):
                await pause_sleep(FETCH_PAUSE_SECONDS)

        if status == "success":
            summary = (
                f"Library facts: {counts['fetched']} fetched ({counts['resolved']} IMDb-only resolved), "
                f"{counts['missing']} missing, {counts['failed']} failed, {counts['calls']} TMDb call(s); "
                f"{total_due} due, {len(planned)} attempted."
            )
        detail.update({"due": total_due, "attempted": len(planned), **counts})
        service._update_task(
            task_id,
            status=status,
            summary=summary,
            progress_current=len(planned),
            progress_total=len(planned),
            current_label="",
            detail_payload=detail,
            finished=True,
        )
    except Exception as exc:  # noqa: BLE001 - the task row must record the failure
        summary = f"Library Facts failed: {str(exc)[:300]}"
        logger.exception("Library Facts failed")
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


# ---------------------------------------------------------------------------
# Snapshot for the settings page and the API


def count_pending_facts(service: Any, now: datetime | None = None) -> int:
    """How many library titles still need TMDb facts (missing, stale or retryable)."""
    current = now or datetime.utcnow()
    with service.session_scope() as session:
        library_titles = collect_library_titles(session)
        facts_rows = {row.title_key: row for row in session.scalars(select(LibraryFact))}
    return len(_due_titles(library_titles, facts_rows, current))


def build_snapshot(service: Any) -> dict[str, Any]:
    settings = _settings_of(service)
    now = datetime.utcnow()
    with service.session_scope() as session:
        library_titles = collect_library_titles(session)
        facts_rows = {row.title_key: row for row in session.scalars(select(LibraryFact))}
    due = _due_titles(library_titles, facts_rows, now)
    available_titles = [entry for entry in library_titles if entry.get("available")]
    without_ids = [
        entry
        for entry in available_titles
        if not entry.get("tmdb_id") and not str(entry.get("imdb_id") or "").lower().startswith("tt")
    ]
    fetched = [row.fetched_at for row in facts_rows.values() if row.fetched_at]
    return {
        "enabled": bool(getattr(settings, "library_facts_enabled", False)),
        "tmdb_enabled": _tmdb_enabled(getattr(service, "tmdb", None)),
        "library_titles": len(available_titles),
        "with_facts": sum(1 for row in facts_rows.values() if row.status == "ok"),
        "missing": sum(1 for row in facts_rows.values() if row.status == "missing"),
        "failed": sum(1 for row in facts_rows.values() if row.status == "failed"),
        "due": len(due),
        "without_ids": len(without_ids),
        "refresh_days": REFRESH_DAYS,
        "oldest_fetched_at": min(fetched).isoformat() + "Z" if fetched else None,
        "newest_fetched_at": max(fetched).isoformat() + "Z" if fetched else None,
        "slug_helper": v041_slug("Example Title"),
        "task": service.get_task_snapshot(ENGINE),
    }
