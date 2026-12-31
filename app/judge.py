from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import statistics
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
from app.core.v040_liking import viewing_record_lookup
from app.core.v041_phantom import filter_phantom_history_items
from app.core.v041_replay import V041ReplayRefused, evaluate_v041_replay_file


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


def _library_candidates(library: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
    candidates: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    missing_added_date = 0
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
        added_at = parse_timestamp(item.get("DateCreated") or item.get("DateAdded"))
        if added_at <= 0:
            missing_added_date += 1
        candidate["_library_added_at"] = added_at
        candidate["_library_item_id"] = str(item.get("Id") or "").strip()
        candidates.append(candidate)
    candidates.sort(
        key=lambda candidate: (
            str(candidate.get("title") or "").casefold(),
            str(candidate.get("media_type") or ""),
            int(candidate.get("media_id") or 0),
        )
    )
    return candidates, missing_added_date


def _candidate_identity(candidate: dict[str, Any]) -> tuple[str, str]:
    return (
        str(candidate.get("media_type") or ""),
        str(candidate.get("title") or "").casefold(),
    )


def _periods_from_cutoffs(cutoff_days: tuple[int, ...]) -> list[dict[str, Any]]:
    boundaries = sorted({max(1, int(days)) for days in cutoff_days})
    periods: list[dict[str, Any]] = []
    previous = 0
    for days in boundaries:
        periods.append(
            {
                "label": f"{previous}-{days}d",
                "cutoff_days": days,
                "previous_days": previous,
            }
        )
        previous = days
    return periods


def _user_holdout(
    history: list[dict[str, Any]],
    cutoff_days: int,
    previous_days: int,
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
    upper = newest if previous_days <= 0 else newest - (max(0, int(previous_days)) * 86400)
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
        if first > cutoff and first <= upper
    }
    training_history.sort(
        key=lambda item: (
            -_event_last_played(item),
            str(
                VanguarrService._seed_title(
                    item,
                    VanguarrService._map_history_media_type(item.get("Type")) or "movie",
                )
                or ""
            ).casefold(),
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


def _median_rank_percentile(ranked_identities: list[tuple[str, str]], hidden: set[tuple[str, str]]) -> float | None:
    if not hidden:
        return None
    total = len(ranked_identities)
    rank_lookup: dict[tuple[str, str], int] = {}
    for index, identity in enumerate(ranked_identities, start=1):
        rank_lookup.setdefault(identity, index)
    percentiles: list[float] = []
    for identity in sorted(hidden):
        rank = rank_lookup.get(identity)
        if rank is None or total <= 0:
            percentiles.append(0.0)
        elif total == 1:
            percentiles.append(1.0)
        else:
            percentiles.append(1.0 - ((rank - 1) / (total - 1)))
    return round(float(statistics.median(percentiles)), 6)


def _list_metrics(
    ranked: list[tuple[dict[str, Any], float]],
    hidden: set[tuple[str, str]],
) -> dict[str, Any]:
    ranked_identities = [_candidate_identity(candidate) for candidate, _score in ranked]
    top = ranked[:TOP_N]
    hidden_count = len(hidden)

    def hits_at(k: int) -> int:
        return sum(1 for identity in ranked_identities[:k] if identity in hidden)

    first_hit_rank = next(
        (index for index, identity in enumerate(ranked_identities, start=1) if identity in hidden),
        None,
    )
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
        "hits_at_20": hits_at(20),
        "recall@20": round(hits_at(20) / hidden_count, 6) if hidden_count else None,
        "recall@50": round(hits_at(50) / hidden_count, 6) if hidden_count else None,
        "recall@100": round(hits_at(100) / hidden_count, 6) if hidden_count else None,
        "ndcg@20": round(_ndcg_at_k(ranked_identities, hidden, TOP_N), 6) if hidden_count else None,
        "mrr": round(1.0 / first_hit_rank, 6) if first_hit_rank else (0.0 if hidden_count else None),
        "first_hit_rank": first_hit_rank,
        "median_rank_percentile": _median_rank_percentile(ranked_identities, hidden),
        "distinct_genres": len(genres),
        "top_genre_share": round(max(genres.values()) / total_genre_mentions, 6) if total_genre_mentions else 0.0,
        "score_spread": round(max(scores) - min(scores), 6) if scores else 0.0,
    }


def _chance_mrr(eligible_count: int, hidden_count: int) -> float | None:
    if hidden_count <= 0:
        return None
    if eligible_count <= 0 or hidden_count > eligible_count:
        return 0.0
    miss_probability = 1.0
    expected = 0.0
    for rank in range(1, eligible_count + 1):
        remaining = eligible_count - rank + 1
        if remaining <= 0:
            break
        hit_probability = miss_probability * (hidden_count / remaining)
        expected += hit_probability / rank
        non_hidden_remaining = (eligible_count - hidden_count) - (rank - 1)
        if non_hidden_remaining <= 0:
            break
        miss_probability *= non_hidden_remaining / remaining
        if miss_probability < 1e-12:
            break
    return round(expected, 6)


def _chance_metrics(eligible_count: int, hidden_count: int) -> dict[str, Any]:
    if hidden_count <= 0:
        return {
            "hidden_count": 0,
            "top_count": min(TOP_N, eligible_count),
            "recall@20": None,
            "recall@50": None,
            "recall@100": None,
            "ndcg@20": None,
            "mrr": None,
            "median_rank_percentile": None,
        }
    if eligible_count <= 0:
        return {
            "hidden_count": hidden_count,
            "top_count": 0,
            "recall@20": 0.0,
            "recall@50": 0.0,
            "recall@100": 0.0,
            "ndcg@20": 0.0,
            "mrr": 0.0,
            "median_rank_percentile": 0.0,
        }

    def recall_at(k: int) -> float:
        return round(min(k, eligible_count) / eligible_count, 6)

    ideal_hits = min(hidden_count, TOP_N)
    ideal_dcg = sum(1.0 / math.log2(index + 1) for index in range(1, ideal_hits + 1))
    expected_dcg = (hidden_count / eligible_count) * sum(
        1.0 / math.log2(index + 1) for index in range(1, min(TOP_N, eligible_count) + 1)
    )
    ndcg = expected_dcg / ideal_dcg if ideal_dcg else None
    return {
        "hidden_count": hidden_count,
        "top_count": min(TOP_N, eligible_count),
        "recall@20": recall_at(20),
        "recall@50": recall_at(50),
        "recall@100": recall_at(100),
        "ndcg@20": round(ndcg, 6) if ndcg is not None else None,
        "mrr": _chance_mrr(eligible_count, hidden_count),
        "median_rank_percentile": 0.5,
    }


def _popularity_quality_score(candidate: dict[str, Any]) -> float:
    rating = float(candidate.get("rating") or 0.0)
    votes = max(0.0, float(candidate.get("vote_count") or 0.0))
    popularity = max(0.0, float(candidate.get("popularity") or 0.0))
    return round(2.0 * rating + math.log1p(votes) + math.log1p(popularity), 6)


def _sort_ranked(scored: list[tuple[dict[str, Any], float]]) -> list[tuple[dict[str, Any], float]]:
    return sorted(
        scored,
        key=lambda pair: (
            -float(pair[1]),
            str(pair[0].get("media_type") or ""),
            str(pair[0].get("title") or "").casefold(),
            int(pair[0].get("media_id") or 0),
        ),
    )


def _quality_rows(
    eligible: list[dict[str, Any]],
    hidden: set[tuple[str, str]],
) -> dict[str, Any]:
    hidden_movie = {identity for identity in hidden if identity[0] == "movie"}
    hidden_tv = {identity for identity in hidden if identity[0] == "tv"}
    scored = [
        (candidate, _popularity_quality_score(candidate))
        for candidate in eligible
    ]
    ranked = _sort_ranked(scored)
    movie_ranked = [pair for pair in ranked if _candidate_identity(pair[0])[0] == "movie"]
    tv_ranked = [pair for pair in ranked if _candidate_identity(pair[0])[0] == "tv"]
    return {
        "overall": _list_metrics(ranked, hidden),
        "movie": _list_metrics(movie_ranked, hidden_movie),
        "tv": _list_metrics(tv_ranked, hidden_tv),
    }


def _chance_rows(
    eligible: list[dict[str, Any]],
    hidden: set[tuple[str, str]],
) -> dict[str, Any]:
    counts = {
        "overall": (len(eligible), len(hidden)),
        "movie": (
            sum(1 for candidate in eligible if _candidate_identity(candidate)[0] == "movie"),
            sum(1 for identity in hidden if identity[0] == "movie"),
        ),
        "tv": (
            sum(1 for candidate in eligible if _candidate_identity(candidate)[0] == "tv"),
            sum(1 for identity in hidden if identity[0] == "tv"),
        ),
    }
    return {
        key: _chance_metrics(eligible_count, hidden_count)
        for key, (eligible_count, hidden_count) in counts.items()
    }


def _evaluate_user_period(
    username: str,
    history: list[dict[str, Any]],
    hearts: list[dict[str, Any]],
    library_candidates: list[dict[str, Any]],
    variant: ScoringVariant,
    cutoff_days: int,
    previous_days: int,
    *,
    users: list[dict[str, Any]] | None = None,
    metadata: dict[str, Any] | None = None,
    movielens: Any = None,
    viewing_record: dict[str, Any] | None = None,
) -> dict[str, Any]:
    holdout = _user_holdout(history, cutoff_days, previous_days)
    cutoff = holdout["cutoff"]
    hidden_all: set[tuple[str, str]] = holdout["hidden_keys"]
    watched_before: set[tuple[str, str]] = holdout["watched_before_keys"]
    if cutoff is None:
        available_candidates: list[dict[str, Any]] = []
    else:
        available_candidates = [
            candidate
            for candidate in library_candidates
            if 0 < float(candidate.get("_library_added_at") or 0.0) <= cutoff
        ]
    available_identities = {_candidate_identity(candidate) for candidate in available_candidates}
    hidden = hidden_all & available_identities
    hidden_movie = {identity for identity in hidden if identity[0] == "movie"}
    hidden_tv = {identity for identity in hidden if identity[0] == "tv"}

    eligible = [
        candidate
        for candidate in available_candidates
        if _candidate_identity(candidate) not in watched_before
    ]
    profile = variant.build_profile(username, holdout["training_history"], hearts)
    if variant.rank_with_context is not None:
        user_record = next(
            (
                user
                for user in (users or [])
                if str(user.get("username") or user.get("Name") or "").casefold()
                == username.casefold()
            ),
            {},
        )
        context = {
            "username": username,
            "history": holdout["training_history"],
            "full_history": history,
            "hearts": hearts,
            "cutoff": cutoff,
            "timezone": Settings().timezone,
            "users": users or [],
            "metadata": metadata or {},
            "movielens": movielens,
            "library_candidates": available_candidates,
            "enjoyment": user_record.get("enjoyment"),
            "viewing_record": user_record.get("viewing_record")
            or viewing_record_lookup(
                viewing_record,
                username=username,
                cutoff_ts=cutoff,
            )
            or None,
        }
        scored = variant.rank_with_context(profile, eligible, context)
    else:
        scored = variant.rank_candidates(profile, eligible)
    ranked = _sort_ranked(scored)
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
        "chance": _chance_rows(eligible, hidden),
        "popularity_quality_only": _quality_rows(eligible, hidden),
    }


def _mean(values: list[float]) -> float | None:
    if not values:
        return None
    return round(sum(values) / len(values), 6)


def _aggregate_metric_group(entries: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "evaluations": len(entries),
        "recall@20": _mean([entry["recall@20"] for entry in entries if entry.get("recall@20") is not None]),
        "recall@50": _mean([entry["recall@50"] for entry in entries if entry.get("recall@50") is not None]),
        "recall@100": _mean([entry["recall@100"] for entry in entries if entry.get("recall@100") is not None]),
        "ndcg@20": _mean([entry["ndcg@20"] for entry in entries if entry.get("ndcg@20") is not None]),
        "mrr": _mean([entry["mrr"] for entry in entries if entry.get("mrr") is not None]),
        "median_rank_percentile": _mean(
            [entry["median_rank_percentile"] for entry in entries if entry.get("median_rank_percentile") is not None]
        ),
        "distinct_genres": _mean(
            [entry["distinct_genres"] for entry in entries if entry.get("distinct_genres") is not None]
        ),
        "top_genre_share": _mean(
            [entry["top_genre_share"] for entry in entries if entry.get("top_genre_share") is not None]
        ),
        "score_spread": _mean([entry["score_spread"] for entry in entries if entry.get("score_spread") is not None]),
    }


def _aggregate_variant(
    users: dict[str, dict[str, dict[str, Any]]],
    periods: list[dict[str, Any]],
) -> dict[str, Any]:
    hidden_total = 0
    hidden_movie = 0
    hidden_tv = 0
    hidden_not_in_library = 0
    evaluations = 0
    by_period: dict[str, dict[str, int]] = {}
    for period in periods:
        by_period[period["label"]] = {
            "hidden_total": 0,
            "hidden_movie": 0,
            "hidden_tv": 0,
            "user_evaluations": 0,
        }
    grouped: dict[str, list[dict[str, Any]]] = {"overall": [], "movie": [], "tv": []}
    chance_grouped: dict[str, list[dict[str, Any]]] = {"overall": [], "movie": [], "tv": []}
    quality_grouped: dict[str, list[dict[str, Any]]] = {"overall": [], "movie": [], "tv": []}

    for user_result in users.values():
        for period in periods:
            label = period["label"]
            result = user_result[label]
            hidden_total += int(result["hidden_total"])
            hidden_movie += int(result["hidden_movie"])
            hidden_tv += int(result["hidden_tv"])
            hidden_not_in_library += int(result["hidden_not_in_library"])
            by_period[label]["hidden_total"] += int(result["hidden_total"])
            by_period[label]["hidden_movie"] += int(result["hidden_movie"])
            by_period[label]["hidden_tv"] += int(result["hidden_tv"])
            if int(result["hidden_in_library"]) > 0:
                evaluations += 1
                by_period[label]["user_evaluations"] += 1
                for group in ("overall", "movie", "tv"):
                    grouped[group].append(result[group])
                    chance_grouped[group].append(result["chance"][group])
                    quality_grouped[group].append(result["popularity_quality_only"][group])

    summary_groups: dict[str, Any] = {}
    for group in ("overall", "movie", "tv"):
        summary_groups[group] = _aggregate_metric_group(grouped[group])
    return {
        "hidden_total": hidden_total,
        "hidden_movie": hidden_movie,
        "hidden_tv": hidden_tv,
        "hidden_not_in_library": hidden_not_in_library,
        "evaluations_with_hidden": evaluations,
        "by_period": by_period,
        **summary_groups,
        "chance": {
            group: _aggregate_metric_group(chance_grouped[group])
            for group in ("overall", "movie", "tv")
        },
        "popularity_quality_only": {
            group: _aggregate_metric_group(quality_grouped[group])
            for group in ("overall", "movie", "tv")
        },
    }


def _sample_warnings(
    summary: dict[str, Any],
    *,
    library_missing_added_date: int,
) -> list[str]:
    warnings: list[str] = []
    if int(summary["hidden_movie"]) < SMALL_HOLDOUT_WARNING_THRESHOLD:
        warnings.append(
            f"Only {summary['hidden_movie']} hidden movies across all users/periods "
            f"(threshold {SMALL_HOLDOUT_WARNING_THRESHOLD}); movie metrics are noisy and must not be sold as progress."
        )
    if int(summary["hidden_tv"]) < SMALL_HOLDOUT_WARNING_THRESHOLD:
        warnings.append(
            f"Only {summary['hidden_tv']} hidden shows across all users/periods "
            f"(threshold {SMALL_HOLDOUT_WARNING_THRESHOLD}); show metrics are noisy and must not be sold as progress."
        )
    warnings.append(
        f"Holdout totals for this run: {summary['hidden_total']} hidden titles in library "
        f"({summary['hidden_movie']} movies, {summary['hidden_tv']} shows) across "
        f"{summary['evaluations_with_hidden']} user/period evaluations; each title is counted once in "
        "non-overlapping periods. Treat differences at these counts as noise, not proof."
    )
    if library_missing_added_date:
        warnings.append(
            f"{library_missing_added_date} library item(s) had no DateCreated/DateAdded and were excluded as not provably available at any cutoff."
        )
    return warnings


def evaluate_export(
    export: dict[str, Any],
    *,
    variant_names: list[str] | None = None,
    cutoff_days: tuple[int, ...] = DEFAULT_CUTOFF_DAYS,
    metadata: dict[str, Any] | None = None,
    movielens: Any = None,
    viewing_record: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if not isinstance(export, dict):
        raise ValueError("Export must be a JSON object.")
    requested = variant_names or ["baseline"]
    variants = [get_variant(name) for name in requested]
    if viewing_record is None and isinstance(export.get("viewing_record"), dict):
        viewing_record = export.get("viewing_record")
    users_raw = export.get("users")
    if not isinstance(users_raw, list):
        raise ValueError("Export is missing the users list.")
    library_items = export.get("library") if isinstance(export.get("library"), list) else []
    library_candidates, missing_added_date = _library_candidates(library_items)
    if not library_candidates:
        raise ValueError("Export library has no usable movie or show candidates with provider ids.")
    periods = _periods_from_cutoffs(cutoff_days)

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
        "periods": periods,
        "top_n": TOP_N,
        "library_titles": len(library_candidates),
        "library_missing_added_date": missing_added_date,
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
            period_results: dict[str, Any] = {}
            for period in periods:
                period_results[period["label"]] = _evaluate_user_period(
                    username,
                    history,
                    hearts,
                    library_candidates,
                    variant,
                    int(period["cutoff_days"]),
                    int(period["previous_days"]),
                    users=users_sorted,
                    metadata=metadata,
                    movielens=movielens,
                    viewing_record=viewing_record,
                )
            user_results[username] = period_results
        summary = _aggregate_variant(user_results, periods)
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
        "periods": len(periods),
    }
    output["warnings"] = (
        _sample_warnings(first_summary, library_missing_added_date=missing_added_date)
        if first_summary
        else []
    )
    return output


def evaluate_export_file(
    path: Path,
    *,
    variant_names: list[str] | None = None,
    cutoff_days: tuple[int, ...] = DEFAULT_CUTOFF_DAYS,
    metadata: dict[str, Any] | None = None,
    movielens: Any = None,
    viewing_record: dict[str, Any] | None = None,
) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        export = json.load(handle)
    return evaluate_export(
        export,
        variant_names=variant_names,
        cutoff_days=cutoff_days,
        metadata=metadata,
        movielens=movielens,
        viewing_record=viewing_record,
    )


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
        history = filter_phantom_history_items(history)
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
        help=(
            "Comma-separated variant names. Known variants: baseline, step1_genre_vocab, "
            "step2_history_decay, step2_halflife_30, step2_halflife_180, step3_separate_tastes, "
            "step4_distinctiveness, combo_1_2, combo_1_2_halflife_30, combo_1_2_halflife_180, "
            "combo_1_3, combo_1_2_3, v040_part3_candidates, v040_part4_ranking, "
            "v040_movies_part3, RECIPE, v041_recipe, v041_recipe_seasonal and the six v040_ablate_<source> variants."
        ),
    )
    evaluate_parser.add_argument(
        "--metadata",
        type=Path,
        default=None,
        help="Optional local TMDb metadata JSON (never bundled in the repo or image).",
    )
    evaluate_parser.add_argument(
        "--movielens",
        type=Path,
        default=None,
        help="Optional local MovieLens similarity JSON mapping liked TMDb ids to candidate similarities.",
    )
    evaluate_parser.add_argument(
        "--viewing-record",
        type=Path,
        default=None,
        help=(
            "Optional local viewing-record JSON (part 1 build_viewing_record output shape) "
            "used for liking/enjoyment targets and show start dates."
        ),
    )
    evaluate_parser.add_argument(
        "--cutoffs",
        default=",".join(str(days) for days in DEFAULT_CUTOFF_DAYS),
        help="Comma-separated period boundaries in days (default 14,30,90 giving non-overlapping 0-14d, 14-30d, 30-90d periods).",
    )
    evaluate_parser.add_argument("--output", type=Path, default=None, help="Optional report path; default stdout.")

    replay_parser = subparsers.add_parser(
        "replay-v041",
        help=(
            "V-041 day-by-day replay over a local v041.judge_export export "
            "(12h pre-start profiles, movies and shows ranked apart). Offline; no model calls."
        ),
    )
    replay_parser.add_argument("--export", required=True, type=Path, help="Local V-041 judge export JSON.")
    replay_parser.add_argument(
        "--variants",
        default="RECIPE",
        help="Comma-separated replay variants to request (RECIPE / v041_recipe / v041_recipe_seasonal; today and chance are always reported).",
    )
    replay_parser.add_argument(
        "--bootstrap-samples",
        type=int,
        default=4000,
        help="Bootstrap resamples by person-week for gain 95%% range (default 4000).",
    )
    replay_parser.add_argument("--output", type=Path, default=None, help="Optional report path; default stdout.")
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

    if args.command == "replay-v041":
        try:
            report = evaluate_v041_replay_file(
                args.export,
                variants=[
                    name.strip()
                    for name in str(args.variants).split(",")
                    if name.strip()
                ],
                bootstrap_samples=max(0, int(args.bootstrap_samples)),
                timezone=Settings().timezone,
            )
        except V041ReplayRefused as exc:
            print(str(exc), file=sys.stderr)
            return 1
        except Exception as exc:
            print(f"V-041 replay failed: {exc}", file=sys.stderr)
            return 1
        rendered = json.dumps(report, ensure_ascii=True, indent=2, sort_keys=True)
        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(rendered + "\n", encoding="utf-8")
            print(f"Report written to {args.output}")
        else:
            print(rendered)
        return 0

    try:
        metadata = None
        if args.metadata:
            with args.metadata.open("r", encoding="utf-8") as handle:
                metadata = json.load(handle)
        movielens = None
        if args.movielens:
            with args.movielens.open("r", encoding="utf-8") as handle:
                movielens = json.load(handle)
        viewing_record = None
        if args.viewing_record:
            with args.viewing_record.open("r", encoding="utf-8") as handle:
                viewing_record = json.load(handle)
        report = evaluate_export_file(
            args.export,
            variant_names=[name.strip() for name in str(args.variants).split(",") if name.strip()],
            cutoff_days=_parse_cutoffs(args.cutoffs),
            metadata=metadata,
            movielens=movielens,
            viewing_record=viewing_record,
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
