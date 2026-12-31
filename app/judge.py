from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

os.environ.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")

from app.api.jellyfin import JellyfinClient
from app.core.scoring import ScoringVariant, get_variant, parse_timestamp
from app.core.services import VanguarrService
from app.core.settings import Settings


EXPORT_SCHEMA = "vanguarr.judge.export.v1"
DEFAULT_CUTOFF_DAYS = (14, 30, 90)
SMALL_HOLDOUT_WARNING_THRESHOLD = 10
TOP_N = 20


def _history_identity(item: dict[str, Any]) -> tuple[str, str] | None:
    media_type = VanguarrService._map_history_media_type(item.get("Type"))
    if media_type not in {"movie", "tv"}:
        return None
    title = VanguarrService._seed_title(item, media_type).strip()
    if not title:
        return None
    return media_type, title.casefold()


def _event_last_played(item: dict[str, Any]) -> float:
    user_data = item.get("UserData") if isinstance(item.get("UserData"), dict) else {}
    return parse_timestamp(user_data.get("LastPlayedDate") or item.get("LastPlayedDate"))


def _library_candidates(library: list[dict[str, Any]]) -> list[dict[str, Any]]:
    candidates: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for item in library:
        candidate = VanguarrService._library_item_to_candidate(item)
        if candidate is None:
            continue
        media_type = str(candidate.get("media_type") or "")
        title = str(candidate.get("title") or "").strip()
        if media_type not in {"movie", "tv"} or not title:
            continue
        key = (media_type, title.casefold())
        if key in seen:
            continue
        seen.add(key)
        candidates.append(candidate)
    candidates.sort(
        key=lambda candidate: (
            str(candidate.get("title") or "").casefold(),
            str(candidate.get("media_type") or ""),
            int(candidate.get("media_id") or 0),
        )
    )
    return candidates


def _candidate_identity(candidate: dict[str, Any]) -> tuple[str, str]:
    return (
        str(candidate.get("media_type") or ""),
        str(candidate.get("title") or "").casefold(),
    )


def _user_holdout(
    history: list[dict[str, Any]],
    cutoff_days: int,
) -> dict[str, Any]:
    dated_events: list[tuple[float, dict[str, Any], tuple[str, str] | None]] = []
    for item in history:
        if not isinstance(item, dict):
            continue
        key = _history_identity(item)
        stamp = _event_last_played(item)
        dated_events.append((stamp, item, key))

    timestamps = [stamp for stamp, _item, key in dated_events if key is not None and stamp > 0]
    if not timestamps:
        return {
            "cutoff": None,
            "newest_played": None,
            "hidden_keys": set(),
            "watched_before_keys": set(),
            "training_history": [],
        }

    newest = max(timestamps)
    cutoff = newest - (max(1, int(cutoff_days)) * 86400)
    first_seen: dict[tuple[str, str], float] = {}
    watched_before: set[tuple[str, str]] = set()
    training_history: list[dict[str, Any]] = []
    for stamp, item, key in dated_events:
        if stamp <= cutoff and stamp > 0:
            training_history.append(item)
            if key is not None:
                watched_before.add(key)
        if key is not None and stamp > 0:
            previous = first_seen.get(key)
            if previous is None or stamp < previous:
                first_seen[key] = stamp

    hidden_keys = {
        key
        for key, first in first_seen.items()
        if first > cutoff
    }
    training_history.sort(
        key=lambda item: (
            -_event_last_played(item),
            str(VanguarrService._seed_title(item, VanguarrService._map_history_media_type(item.get("Type")) or "movie") or "").casefold(),
            str(item.get("Type") or ""),
        )
    )
    return {
        "cutoff": cutoff,
        "newest_played": newest,
        "hidden_keys": hidden_keys,
        "watched_before_keys": watched_before,
        "training_history": training_history,
    }


def _ndcg_at_k(ranked_identities: list[tuple[str, str]], hidden: set[tuple[str, str]], k: int) -> float:
    hits_at_k = min(len(hidden), k)
    if hits_at_k <= 0:
        return 0.0
    dcg = 0.0
    for index, identity in enumerate(ranked_identities[:k], start=1):
        if identity in hidden:
            dcg += 1.0 / math.log2(index + 1)
    ideal = sum(1.0 / math.log2(index + 1) for index in range(1, hits_at_k + 1))
    return dcg / ideal if ideal else 0.0


def _list_metrics(
    ranked: list[tuple[dict[str, Any], float]],
    hidden: set[tuple[str, str]],
) -> dict[str, Any]:
    ranked_identities = [_candidate_identity(candidate) for candidate, _score in ranked]
    top = ranked[:TOP_N]
    hits = [identity for identity in ranked_identities[:TOP_N] if identity in hidden]
    first_hit_rank = next(
        (index for index, identity in enumerate(ranked_identities, start=1) if identity in hidden),
        None,
    )
    hidden_count = len(hidden)
    genres: Counter[str] = Counter()
    for candidate, _score in top:
        for genre in candidate.get("genres", []) if isinstance(candidate.get("genres"), list) else []:
            cleaned = str(genre).strip()
            if cleaned:
                genres[cleaned.casefold()] += 1
    total_genre_mentions = sum(genres.values())
    scores = [float(score) for _candidate, score in top]
    return {
        "hidden_count": hidden_count,
        "top_count": len(top),
        "hits_at_20": len(hits),
        "recall@20": round(len(hits) / hidden_count, 6) if hidden_count else None,
        "ndcg@20": round(_ndcg_at_k(ranked_identities, hidden, TOP_N), 6) if hidden_count else None,
        "mrr": round(1.0 / first_hit_rank, 6) if first_hit_rank else (0.0 if hidden_count else None),
        "first_hit_rank": first_hit_rank,
        "distinct_genres": len(genres),
        "top_genre_share": round(max(genres.values()) / total_genre_mentions, 6) if total_genre_mentions else 0.0,
        "score_spread": round(max(scores) - min(scores), 6) if scores else 0.0,
    }


def _evaluate_user_cutoff(
    username: str,
    history: list[dict[str, Any]],
    hearts: list[dict[str, Any]],
    library_candidates: list[dict[str, Any]],
    variant: ScoringVariant,
    cutoff_days: int,
) -> dict[str, Any]:
    holdout = _user_holdout(history, cutoff_days)
    hidden_all: set[tuple[str, str]] = holdout["hidden_keys"]
    watched_before: set[tuple[str, str]] = holdout["watched_before_keys"]
    library_identities = {_candidate_identity(candidate) for candidate in library_candidates}
    hidden = hidden_all & library_identities
    hidden_movie = {identity for identity in hidden if identity[0] == "movie"}
    hidden_tv = {identity for identity in hidden if identity[0] == "tv"}

    eligible = [
        candidate
        for candidate in library_candidates
        if _candidate_identity(candidate) not in watched_before
    ]
    profile = variant.build_profile(username, holdout["training_history"], hearts)
    scored = variant.rank_candidates(profile, eligible)
    ranked = sorted(
        scored,
        key=lambda pair: (
            -float(pair[1]),
            str(pair[0].get("media_type") or ""),
            str(pair[0].get("title") or "").casefold(),
            int(pair[0].get("media_id") or 0),
        ),
    )
    movie_ranked = [pair for pair in ranked if _candidate_identity(pair[0])[0] == "movie"]
    tv_ranked = [pair for pair in ranked if _candidate_identity(pair[0])[0] == "tv"]

    return {
        "hidden_total": len(hidden_all),
        "hidden_in_library": len(hidden),
        "hidden_movie": len(hidden_movie),
        "hidden_tv": len(hidden_tv),
        "hidden_not_in_library": len(hidden_all) - len(hidden),
        "eligible_library_titles": len(eligible),
        "overall": _list_metrics(ranked, hidden),
        "movie": _list_metrics(movie_ranked, hidden_movie),
        "tv": _list_metrics(tv_ranked, hidden_tv),
    }


def _mean(values: list[float]) -> float | None:
    if not values:
        return None
    return round(sum(values) / len(values), 6)


def _aggregate_variant(
    users: dict[str, dict[str, dict[str, Any]]],
    cutoff_days: tuple[int, ...],
) -> dict[str, Any]:
    hidden_total = 0
    hidden_movie = 0
    hidden_tv = 0
    hidden_not_in_library = 0
    evaluations = 0
    by_cutoff: dict[str, dict[str, int]] = {}
    grouped: dict[str, list[dict[str, Any]]] = {"overall": [], "movie": [], "tv": []}
    for label in [f"{days}d" for days in cutoff_days]:
        by_cutoff[label] = {
            "hidden_total": 0,
            "hidden_movie": 0,
            "hidden_tv": 0,
            "user_evaluations": 0,
        }
    for user_result in users.values():
        for label, result in user_result.items():
            hidden_total += int(result["hidden_total"])
            hidden_movie += int(result["hidden_movie"])
            hidden_tv += int(result["hidden_tv"])
            hidden_not_in_library += int(result["hidden_not_in_library"])
            by_cutoff[label]["hidden_total"] += int(result["hidden_total"])
            by_cutoff[label]["hidden_movie"] += int(result["hidden_movie"])
            by_cutoff[label]["hidden_tv"] += int(result["hidden_tv"])
            if int(result["hidden_in_library"]) > 0:
                evaluations += 1
                by_cutoff[label]["user_evaluations"] += 1
                for group in ("overall", "movie", "tv"):
                    grouped[group].append(result[group])

    summary_groups: dict[str, Any] = {}
    for group in ("overall", "movie", "tv"):
        entries = grouped[group]
        summary_groups[group] = {
            "evaluations": len(entries),
            "recall@20": _mean([entry["recall@20"] for entry in entries if entry["recall@20"] is not None]),
            "ndcg@20": _mean([entry["ndcg@20"] for entry in entries if entry["ndcg@20"] is not None]),
            "mrr": _mean([entry["mrr"] for entry in entries if entry["mrr"] is not None]),
            "distinct_genres": _mean([entry["distinct_genres"] for entry in entries]),
            "top_genre_share": _mean([entry["top_genre_share"] for entry in entries]),
            "score_spread": _mean([entry["score_spread"] for entry in entries]),
        }
    return {
        "hidden_total": hidden_total,
        "hidden_movie": hidden_movie,
        "hidden_tv": hidden_tv,
        "hidden_not_in_library": hidden_not_in_library,
        "evaluations_with_hidden": evaluations,
        "by_cutoff": by_cutoff,
        **summary_groups,
    }


def _sample_warnings(summary: dict[str, Any]) -> list[str]:
    warnings: list[str] = []
    if int(summary["hidden_movie"]) < SMALL_HOLDOUT_WARNING_THRESHOLD:
        warnings.append(
            f"Only {summary['hidden_movie']} hidden movies across all users/cutoffs "
            f"(threshold {SMALL_HOLDOUT_WARNING_THRESHOLD}); movie metrics are noisy and must not be sold as progress."
        )
    if int(summary["hidden_tv"]) < SMALL_HOLDOUT_WARNING_THRESHOLD:
        warnings.append(
            f"Only {summary['hidden_tv']} hidden shows across all users/cutoffs "
            f"(threshold {SMALL_HOLDOUT_WARNING_THRESHOLD}); show metrics are noisy and must not be sold as progress."
        )
    warnings.append(
        f"Holdout totals for this run: {summary['hidden_total']} hidden titles in library "
        f"({summary['hidden_movie']} movies, {summary['hidden_tv']} shows) across "
        f"{summary['evaluations_with_hidden']} user/cutoff evaluations; treat differences at these counts as noise, not proof."
    )
    return warnings


def evaluate_export(
    export: dict[str, Any],
    *,
    variant_names: list[str] | None = None,
    cutoff_days: tuple[int, ...] = DEFAULT_CUTOFF_DAYS,
) -> dict[str, Any]:
    if not isinstance(export, dict):
        raise ValueError("Export must be a JSON object.")
    requested = variant_names or ["baseline"]
    variants = [get_variant(name) for name in requested]
    users_raw = export.get("users")
    if not isinstance(users_raw, list):
        raise ValueError("Export is missing the users list.")
    library_candidates = _library_candidates(export.get("library", []) if isinstance(export.get("library"), list) else [])
    if not library_candidates:
        raise ValueError("Export library has no usable movie or show candidates with provider ids.")

    users_sorted = sorted(
        [user for user in users_raw if isinstance(user, dict)],
        key=lambda user: (
            str(user.get("username") or user.get("Name") or "").casefold(),
            str(user.get("jellyfin_user_id") or user.get("Id") or ""),
        ),
    )

    output: dict[str, Any] = {
        "schema": EXPORT_SCHEMA,
        "cutoffs_days": list(cutoff_days),
        "top_n": TOP_N,
        "library_titles": len(library_candidates),
        "variants": {},
    }
    first_summary: dict[str, Any] | None = None
    for variant in variants:
        user_results: dict[str, dict[str, Any]] = {}
        for user in users_sorted:
            username = str(user.get("username") or user.get("Name") or "").strip()
            if not username:
                continue
            history = user.get("history") if isinstance(user.get("history"), list) else []
            hearts = user.get("hearts") if isinstance(user.get("hearts"), list) else []
            cutoff_results: dict[str, Any] = {}
            for days in cutoff_days:
                cutoff_results[f"{int(days)}d"] = _evaluate_user_cutoff(
                    username,
                    history,
                    hearts,
                    library_candidates,
                    variant,
                    int(days),
                )
            user_results[username] = cutoff_results
        summary = _aggregate_variant(user_results, cutoff_days)
        if first_summary is None:
            first_summary = summary
        output["variants"][variant.name] = {
            "description": variant.description,
            "users": user_results,
            "summary": summary,
        }
    output["sample_sizes"] = {
        "hidden_total": first_summary["hidden_total"] if first_summary else 0,
        "hidden_movie": first_summary["hidden_movie"] if first_summary else 0,
        "hidden_tv": first_summary["hidden_tv"] if first_summary else 0,
        "evaluations_with_hidden": first_summary["evaluations_with_hidden"] if first_summary else 0,
    }
    output["warnings"] = _sample_warnings(first_summary) if first_summary else []
    return output


def evaluate_export_file(
    path: Path,
    *,
    variant_names: list[str] | None = None,
    cutoff_days: tuple[int, ...] = DEFAULT_CUTOFF_DAYS,
) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        export = json.load(handle)
    return evaluate_export(export, variant_names=variant_names, cutoff_days=cutoff_days)


async def collect_jellyfin_export(client: Any) -> dict[str, Any]:
    users = await client.list_users()
    exported_users: list[dict[str, Any]] = []
    for user in sorted(
        [item for item in users if isinstance(item, dict)],
        key=lambda item: (str(item.get("Name") or "").casefold(), str(item.get("Id") or "")),
    ):
        username = str(user.get("Name") or "").strip()
        user_id = str(user.get("Id") or "").strip()
        if not username or not user_id:
            continue
        history = await client.get_playback_history(user_id)
        hearts = await client.get_favorite_items(user_id)
        exported_users.append(
            {
                "username": username,
                "jellyfin_user_id": user_id,
                "history": history,
                "hearts": hearts,
            }
        )
    library = await client.get_library_items()
    return {
        "schema": EXPORT_SCHEMA,
        "exported_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
        "users": exported_users,
        "library": library,
    }


def _write_export(path: Path, payload: dict[str, Any], *, force: bool) -> None:
    if path.exists() and not force:
        raise FileExistsError(f"{path} already exists; pass --force to overwrite.")
    path.parent.mkdir(parents=True, exist_ok=True)
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC
    descriptor = os.open(path, flags, 0o600)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=True, indent=2, sort_keys=True)
            handle.write("\n")
    finally:
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m app.judge")
    subparsers = parser.add_subparsers(dest="command", required=True)

    export_parser = subparsers.add_parser(
        "export",
        help="Read-only Jellyfin export of household history, library and hearts for offline evaluation.",
    )
    export_parser.add_argument("--output", required=True, type=Path, help="Local path to write the export JSON.")
    export_parser.add_argument("--base-url", default=None, help="Jellyfin base URL (defaults to JELLYFIN_BASE_URL).")
    export_parser.add_argument("--api-key", default=None, help="Jellyfin API key (defaults to JELLYFIN_API_KEY).")
    export_parser.add_argument("--force", action="store_true", help="Overwrite an existing export file.")

    evaluate_parser = subparsers.add_parser(
        "evaluate",
        help="Offline holdout evaluation over one local export file. No network, no model calls.",
    )
    evaluate_parser.add_argument("--export", required=True, type=Path, help="Local export JSON file.")
    evaluate_parser.add_argument(
        "--variants",
        default="baseline",
        help="Comma-separated variant names. Known variants: baseline.",
    )
    evaluate_parser.add_argument(
        "--cutoffs",
        default=",".join(str(days) for days in DEFAULT_CUTOFF_DAYS),
        help="Comma-separated holdout windows in days (default 14,30,90).",
    )
    evaluate_parser.add_argument("--output", type=Path, default=None, help="Optional report path; default stdout.")
    return parser


def _parse_cutoffs(raw: str) -> tuple[int, ...]:
    values: list[int] = []
    for part in str(raw or "").split(","):
        cleaned = part.strip()
        if not cleaned:
            continue
        days = int(cleaned)
        if days <= 0:
            raise ValueError("Cutoff days must be positive.")
        if days not in values:
            values.append(days)
    if not values:
        raise ValueError("At least one cutoff is required.")
    return tuple(values)


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "export":
        settings = Settings()
        overrides: dict[str, Any] = {"profile_use_full_history": True}
        if args.base_url:
            overrides["jellyfin_base_url"] = args.base_url
        if args.api_key:
            overrides["jellyfin_api_key"] = args.api_key
        settings = settings.model_copy(update=overrides)
        try:
            export = asyncio.run(collect_jellyfin_export(JellyfinClient(settings)))
            _write_export(args.output, export, force=bool(args.force))
        except Exception as exc:
            print(f"Export failed: {exc}", file=sys.stderr)
            return 1
        print(
            f"Export written to {args.output} (owner-only permissions): "
            f"{len(export['users'])} users, {len(export['library'])} library items. "
            "This file holds household viewing data: keep it on this machine and never commit it."
        )
        return 0

    try:
        report = evaluate_export_file(
            args.export,
            variant_names=[name.strip() for name in str(args.variants).split(",") if name.strip()],
            cutoff_days=_parse_cutoffs(args.cutoffs),
        )
    except Exception as exc:
        print(f"Evaluation failed: {exc}", file=sys.stderr)
        return 1
    rendered = json.dumps(report, ensure_ascii=True, indent=2, sort_keys=True)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered + "\n", encoding="utf-8")
        print(f"Report written to {args.output}")
    else:
        print(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
