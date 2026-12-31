"""V-041 judge export writer: the section 6 export for the day-by-day replay.

Build owns producing the real export from local data (`python -m app.core.v041_export`), which
writes `<DATA_DIR>/v041-judge-export.json` outside the repository. Lanes only ever use synthetic
fixtures; nothing from the household is committed or bundled.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Sequence

from app.core.library_facts import collect_library_titles, load_tmdb_facts
from app.core.v041_contract import JUDGE_EXPORT_SCHEMA, v041_timestamp
from app.core.viewing_merge import (
    _jellyfin_ready,
    build_blocked_title_keys,
    build_library_access,
    build_merged_viewing,
)


def _settings_of(service: Any) -> Any:
    settings = service.settings
    if hasattr(settings, "snapshot"):
        return settings.snapshot()
    return settings


def _all_usernames(service: Any, merged: dict[str, Any]) -> list[str]:
    names = set(merged.get("users", {}).keys())
    try:
        names.update(str(name) for name in service.profile_store.list_profiles() if str(name or "").strip())
    except Exception:  # noqa: BLE001 - profiles are optional for the export
        pass
    return sorted(name for name in names if name and name != "unknown")


async def _media_server_usernames(service: Any, settings: Any) -> list[str]:
    if not _jellyfin_ready(settings):
        return []
    try:
        client = service._jellyfin_client()
        users = await client.list_users()
    except Exception:  # noqa: BLE001 - names are best effort; the viewing record still exports
        return []
    names: list[str] = []
    for entry in users if isinstance(users, list) else []:
        if isinstance(entry, dict) and str(entry.get("Name") or "").strip():
            names.append(str(entry["Name"]).strip())
    return sorted(set(names))


async def build_judge_export(
    service: Any,
    *,
    now: datetime | None = None,
    include_history: bool = True,
    diagnostics: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Contract section 6: library titles, per-user viewing/access, household, TMDb facts."""
    current = now or datetime.utcnow()
    diag = diagnostics if diagnostics is not None else {}
    settings = _settings_of(service)
    profiles = sorted(
        str(name) for name in (service.list_profiles() if hasattr(service, "list_profiles") else []) if name
    )
    server_users = await _media_server_usernames(service, settings)
    seed_names = sorted(set(profiles) | set(server_users))
    diag["known_users"] = seed_names
    with service.session_scope() as session:
        library_titles = collect_library_titles(session)
    merged = await build_merged_viewing(
        service,
        usernames=seed_names or None,
        now=current,
        include_history=include_history,
        diagnostics=diag,
    )
    usernames = _all_usernames(service, merged)
    facts = load_tmdb_facts(service)
    access = await build_library_access(service, usernames, diagnostics=diag)

    users: list[dict[str, Any]] = []
    household_viewing: dict[str, dict[str, Any]] = {}
    for username in usernames:
        viewing = merged.get("users", {}).get(username) or {"events": [], "titles": {}}
        household_viewing[username] = viewing
        users.append(
            {
                "username": username,
                "allowed_title_keys": access.get(username),
                "blocked_title_keys": build_blocked_title_keys(service, username, library_titles),
                "hearts": [],
                "viewing": viewing,
            }
        )
    return {
        "schema": JUDGE_EXPORT_SCHEMA,
        "generated_at": v041_timestamp(current),
        "library_titles": library_titles,
        "users": users,
        "household_viewing": household_viewing,
        "tmdb_facts": facts,
    }


async def write_judge_export(
    service: Any,
    output_path: str | Path | None = None,
    *,
    now: datetime | None = None,
    include_history: bool = True,
) -> dict[str, Any]:
    """Write the real export to a local JSON file outside the repo and return summary counts."""
    settings = _settings_of(service)
    path = Path(output_path) if output_path else Path(settings.data_dir) / "v041-judge-export.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    diagnostics: dict[str, Any] = {}
    export = await build_judge_export(
        service,
        now=now,
        include_history=include_history,
        diagnostics=diagnostics,
    )
    path.write_text(json.dumps(export, ensure_ascii=True, indent=1), encoding="utf-8")
    events = sum(len(user["viewing"].get("events", [])) for user in export["users"])
    return {
        "path": str(path),
        "schema": export["schema"],
        "generated_at": export["generated_at"],
        "library_titles": len(export["library_titles"]),
        "users": len(export["users"]),
        "events": events,
        "tmdb_facts": len(export["tmdb_facts"]),
        "diagnostics": diagnostics,
    }


def _build_service() -> Any:
    from app.api.llm import LLMClient
    from app.api.media_server import MediaServerClient
    from app.api.seer import SeerClient
    from app.api.tmdb import TMDbClient
    from app.core.config_store import LiveSettings, SettingsManager
    from app.core.db import SessionLocal, init_db
    from app.core.services import VanguarrService
    from app.core.settings import get_settings

    init_db()
    manager = SettingsManager(get_settings(), SessionLocal)
    manager.sync_bootstrap_defaults()
    live_settings = LiveSettings(manager)
    return VanguarrService(
        settings=live_settings,
        media_server=MediaServerClient(live_settings),
        seer=SeerClient(live_settings),
        tmdb=TMDbClient(live_settings),
        llm=LLMClient(live_settings),
        session_factory=SessionLocal,
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Write the V-041 judge export (vanguarr.v041.judge_export.v1) to a local file."
    )
    parser.add_argument(
        "--output",
        default=None,
        help="Output path (default: <DATA_DIR>/v041-judge-export.json).",
    )
    parser.add_argument(
        "--no-history",
        action="store_true",
        help="Skip the Jellyfin played-history fetch (sessions only).",
    )
    args = parser.parse_args(argv)
    service = _build_service()
    result = asyncio.run(
        write_judge_export(service, args.output, include_history=not args.no_history)
    )
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":  # pragma: no cover - CLI entry point
    sys.exit(main())
