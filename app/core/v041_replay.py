from __future__ import annotations

from collections import Counter, defaultdict
import json
import math
from pathlib import Path
import random
import statistics
from typing import Any, Sequence

from app.core import seasonality
from app.core.v041_scoring import (
    RecipeIndex,
    _group_score_for_indices,
    _household_signal,
    _is_real_event,
    _event_title_key,
    _profile_weights,
    _title_like_flags,
    _user_viewing,
    parse_iso_timestamp,
)


REPLAY_SCHEMA = "vanguarr.v041.replay.v1"
REPLAY_TARGET_OFFSET_SECONDS = 12 * 3600
TARGET_TOP_RANKS = (10, 20, 50)
REPLAY_MIN_MEDIAN_CANDIDATES = 50
REPLAY_MAX_MISSING_ADDED_SHARE = 0.5


class V041ReplayRefused(ValueError):
    """The replay run is degenerate; no report may be produced from it."""


def _median(values: list[float]) -> float | None:
    if not values:
        return None
    return float(statistics.median(values))


def _mean(values: list[float]) -> float | None:
    if not values:
        return None
    return sum(values) / len(values)


def _percentile(values: list[float], percent: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    position = (len(ordered) - 1) * (percent / 100.0)
    lower = int(math.floor(position))
    upper = int(math.ceil(position))
    if lower == upper:
        return float(ordered[lower])
    fraction = position - lower
    return float(ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction)


def _place(scores: Sequence[float], target_position: int) -> float:
    if target_position < 0 or target_position >= len(scores):
        return float("inf")
    target = float(scores[target_position])
    better = 0
    ties = 0
    for score in scores:
        score = float(score)
        if score > target + 1e-9:
            better += 1
        elif abs(score - target) <= 1e-9:
            ties += 1
    return float(better) + (ties - 1) / 2.0


def _library_candidate_from_title(title: dict[str, Any]) -> dict[str, Any]:
    media_type = str(title.get("media_type") or "")
    tmdb_id = title.get("tmdb_id")
    external_ids = {}
    if tmdb_id not in (None, ""):
        external_ids["tmdb"] = str(tmdb_id)
    if title.get("imdb_id"):
        external_ids["imdb"] = str(title.get("imdb_id"))
    year = title.get("year")
    release_date = str(year) if year not in (None, "") else None
    candidate = {
        "media_type": media_type,
        "media_id": int(tmdb_id) if str(tmdb_id or "").isdigit() else title.get("title_key"),
        "title": title.get("title") or "",
        "overview": title.get("overview") or "",
        "genres": title.get("genres") if isinstance(title.get("genres"), list) else [],
        "rating": title.get("community_rating"),
        "vote_count": 0,
        "popularity": 0,
        "release_date": release_date,
        "sources": ["library:indexed"],
        "source_lanes": ["available_library"],
        "external_ids": external_ids,
        "title_key": str(title.get("title_key") or ""),
    }
    if title.get("library_added_at"):
        candidate["library_added_at"] = title.get("library_added_at")
    return candidate


def _history_item_from_event(
    event: dict[str, Any],
    title: dict[str, Any] | None,
) -> dict[str, Any] | None:
    title_key = _event_title_key(event)
    media_type = str((title or {}).get("media_type") or event.get("media_type") or "").strip().lower()
    name = str(event.get("series_name") or (title or {}).get("title") or event.get("title") or "").strip()
    if media_type not in {"movie", "tv"} or not name:
        return None
    item: dict[str, Any] = {
        "Id": str(event.get("item_id") or event.get("event_id") or title_key),
        "Type": "Movie" if media_type == "movie" else "Episode",
        "Genres": (title or {}).get("genres") if isinstance((title or {}).get("genres"), list) else [],
        "Overview": (title or {}).get("overview") or "",
        "UserData": {"LastPlayedDate": event.get("started_at")},
    }
    if media_type == "tv":
        item["SeriesName"] = name
        item["Name"] = str(event.get("title") or name)
        if event.get("series_id"):
            item["SeriesId"] = str(event.get("series_id"))
    else:
        item["Name"] = name
    tmdb_id = (title or {}).get("tmdb_id") or event.get("tmdb_id")
    if tmdb_id not in (None, ""):
        item["ProviderIds"] = {"Tmdb": str(tmdb_id)}
    return item


def _heart_item_from_entry(entry: Any, library_by_key: dict[str, dict[str, Any]]) -> dict[str, Any] | None:
    if not isinstance(entry, dict):
        return None
    title_key = str(entry.get("title_key") or "").strip()
    if title_key and title_key in library_by_key:
        title = library_by_key[title_key]
        media_type = str(title.get("media_type") or "")
        title_name = str(title.get("title") or "")
        tmdb_id = title.get("tmdb_id")
    else:
        media_type = str(entry.get("media_type") or "").strip().lower()
        title_name = str(entry.get("title") or entry.get("Name") or "").strip()
        tmdb_id = entry.get("tmdb_id")
    if media_type not in {"movie", "tv"} or not title_name:
        return None
    item: dict[str, Any] = {
        "Type": "Movie" if media_type == "movie" else "Series",
        "Name": title_name,
    }
    if media_type == "tv":
        item["SeriesName"] = title_name
    if tmdb_id not in (None, ""):
        item["ProviderIds"] = {"Tmdb": str(tmdb_id)}
    return item


def _baseline_scores_for_day(
    *,
    username: str,
    index: RecipeIndex,
    events: list[dict[str, Any]],
    hearts: list[Any],
    cutoff: float,
    library_by_key: dict[str, dict[str, Any]],
    candidates: list[dict[str, Any]],
) -> dict[str, float]:
    from app.core.scoring import get_variant

    history_items: list[dict[str, Any]] = []
    for event in events:
        if not _is_real_event(event):
            continue
        stamp = parse_iso_timestamp(event.get("started_at"))
        if stamp <= 0 or not stamp < cutoff:
            continue
        title_key = _event_title_key(event)
        item = _history_item_from_event(event, library_by_key.get(title_key))
        if item is not None:
            history_items.append(item)
    heart_items = [
        item
        for item in (_heart_item_from_entry(entry, library_by_key) for entry in hearts or [])
        if item is not None
    ]
    variant = get_variant("baseline")
    profile = variant.build_profile(username, history_items, heart_items)
    ranked = variant.rank_candidates(profile, [dict(candidate) for candidate in candidates])
    scores: dict[str, float] = {}
    for candidate, score in ranked:
        title_key = str(candidate.get("title_key") or "")
        if title_key:
            scores[title_key] = float(score)
    return scores


def _target_entries(
    *,
    username: str,
    events: list[dict[str, Any]],
    titles: dict[str, dict[str, Any]],
    index: RecipeIndex,
    library_by_key: dict[str, dict[str, Any]],
    allowed_title_keys: Any,
    blocked_title_keys: Any,
) -> tuple[list[dict[str, Any]], dict[str, Counter[str]]]:
    media_types = {
        title_key: index.media_type_by_index[position]
        for title_key, position in index.index_by_key.items()
    }
    likes, first_starts = _title_like_flags(events, media_types)
    event_media_types = {
        _event_title_key(event): str(event.get("media_type") or "").strip().lower()
        for event in events
        if isinstance(event, dict) and _is_real_event(event)
    }
    allowed_set = (
        {str(key) for key in allowed_title_keys}
        if isinstance(allowed_title_keys, list)
        else None
    )
    blocked_set = {
        str(key) for key in (blocked_title_keys if isinstance(blocked_title_keys, list) else [])
    }
    skipped_by_kind = {
        "skipped_not_in_library": Counter(),
        "skipped_inaccessible": Counter(),
    }
    targets: list[dict[str, Any]] = []
    for title_key, first_stamp in sorted(
        first_starts.items(), key=lambda item: (item[1], item[0])
    ):
        if not likes.get(title_key):
            continue
        media_type = (
            media_types.get(title_key)
            or event_media_types.get(title_key)
            or str(library_by_key.get(title_key, {}).get("media_type") or "")
        )
        if title_key not in index.index_by_key:
            skipped_by_kind["skipped_not_in_library"][media_type] += 1
            continue
        if allowed_set is not None and title_key not in allowed_set:
            skipped_by_kind["skipped_inaccessible"][media_type] += 1
            continue
        if title_key in blocked_set:
            skipped_by_kind["skipped_inaccessible"][media_type] += 1
            continue
        if first_stamp <= 0:
            continue
        targets.append(
            {
                "username": username,
                "title_key": title_key,
                "media_type": media_type,
                "first_real_start": first_stamp,
                "cutoff": first_stamp - REPLAY_TARGET_OFFSET_SECONDS,
            }
        )
    return targets, skipped_by_kind


def _aggregate_entries(
    entries: list[dict[str, Any]],
    *,
    variant_name: str,
    bootstrap_samples: int,
) -> dict[str, Any]:
    if not entries:
        return {
            "targets": 0,
            "people": {},
            "top10": 0,
            "top20": 0,
            "top50": 0,
            "median_place": None,
            "median_candidates": None,
            "per_person": {},
            "weeks_with_a_hit": 0,
            "gain_vs_today_top20": 0,
            "gain_vs_today_top20_ci95": [0, 0],
        }
    places = [float(entry[f"place_{variant_name}"]) for entry in entries]
    candidates = [int(entry["candidate_count"]) for entry in entries]
    per_person: dict[str, dict[str, Any]] = {}
    for username in sorted({entry["username"] for entry in entries}):
        subset = [entry for entry in entries if entry["username"] == username]
        hits = sum(1 for entry in subset if entry[f"place_{variant_name}"] < 20)
        per_person[username] = {
            "targets": len(subset),
            "top20": hits,
            "top20_rate": round(hits / len(subset), 4),
        }
    weeks = {
        (entry["username"], int(entry["first_real_start"] // 604800))
        for entry in entries
        if entry[f"place_{variant_name}"] < 20
    }
    gains_by_week: Counter[tuple[str, int]] = Counter()
    for entry in entries:
        week = (entry["username"], int(entry["first_real_start"] // 604800))
        gain = int(entry[f"place_{variant_name}"] < 20) - int(
            entry["place_today"] < 20
        )
        gains_by_week[week] += gain
    week_values = list(gains_by_week.values())
    gain_total = sum(week_values)
    if bootstrap_samples > 0 and week_values:
        rng = random.Random(0)
        boot = []
        for _ in range(bootstrap_samples):
            total = 0
            for _index in range(len(week_values)):
                total += week_values[rng.randrange(len(week_values))]
            boot.append(float(total))
        ci = [
            round(_percentile(boot, 2.5), 3),
            round(_percentile(boot, 97.5), 3),
        ]
    else:
        ci = [float(gain_total), float(gain_total)]
    return {
        "targets": len(entries),
        "people": dict(
            sorted(Counter(entry["username"] for entry in entries).items())
        ),
        "top10": int(sum(1 for place in places if place < 10)),
        "top20": int(sum(1 for place in places if place < 20)),
        "top50": int(sum(1 for place in places if place < 50)),
        "median_place": round(_median(places), 3) if places else None,
        "median_candidates": round(_median([float(value) for value in candidates]), 3)
        if candidates
        else None,
        "per_person": per_person,
        "weeks_with_a_hit": len(weeks),
        "gain_vs_today_top20": int(gain_total),
        "gain_vs_today_top20_ci95": ci,
    }


def _chance_summary(entries: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "targets": len(entries),
        "top10": round(
            sum(
                min(10, int(entry["candidate_count"])) / max(1, int(entry["candidate_count"]))
                for entry in entries
            ),
            4,
        ),
        "top20": round(
            sum(
                min(20, int(entry["candidate_count"])) / max(1, int(entry["candidate_count"]))
                for entry in entries
            ),
            4,
        ),
        "top50": round(
            sum(
                min(50, int(entry["candidate_count"])) / max(1, int(entry["candidate_count"]))
                for entry in entries
            ),
            4,
        ),
    }


def evaluate_v041_replay(
    export: dict[str, Any],
    *,
    variants: Sequence[str] = ("RECIPE",),
    bootstrap_samples: int = 4000,
    include_targets: bool = False,
    timezone: Any = None,
) -> dict[str, Any]:
    """Day-by-day replay matching V-041 prototype lab2.py/mix2.py."""

    if not isinstance(export, dict):
        raise ValueError("V-041 replay export must be a JSON object.")
    library_titles = export.get("library_titles")
    users_raw = export.get("users")
    if not isinstance(library_titles, list) or not isinstance(users_raw, list):
        raise ValueError("V-041 replay export needs library_titles and users lists.")
    requested_variants = [
        str(name).strip()
        for name in variants
        if str(name).strip().lower() not in {"", "chance", "today"}
    ]
    for name in requested_variants:
        if name not in {"RECIPE", "v041_recipe", "v041", "v041_recipe_seasonal"}:
            raise ValueError(f"Unknown V-041 replay variant: {name}")
    seasonal_variants = [name for name in requested_variants if name == "v041_recipe_seasonal"]
    tmdb_facts = export.get("tmdb_facts") if isinstance(export.get("tmdb_facts"), dict) else {}
    index = RecipeIndex(library_titles, tmdb_facts)
    seasonal_flags = (
        seasonality.seasonal_flags(index.titles, index.facts) if seasonal_variants else []
    )
    library_by_key = {
        str(title["title_key"]): title for title in index.titles
    }
    missing_added_titles = sum(1 for timestamp in index.library_added_ts if timestamp <= 0)

    users_sorted = sorted(
        [user for user in users_raw if isinstance(user, dict)],
        key=lambda user: str(user.get("username") or user.get("Name") or "").casefold(),
    )
    household: dict[str, Any] = {}
    raw_household = export.get("household_viewing")
    if isinstance(raw_household, dict):
        household.update(raw_household)
    for user in users_sorted:
        name = str(user.get("username") or user.get("Name") or "").strip()
        if name and name not in household:
            household[name] = user.get("viewing") or user.get("viewing_record") or {}

    evaluation_rows: list[dict[str, Any]] = []
    per_kind_targets: Counter[str] = Counter()
    per_kind_skipped: dict[str, Counter[str]] = defaultdict(Counter)
    for kind in ("movie", "tv"):
        per_kind_skipped[kind]["thin_profile"] = 0
        per_kind_skipped[kind]["target_not_in_library"] = 0
        per_kind_skipped[kind]["inaccessible"] = 0

    candidate_dicts = [_library_candidate_from_title(title) for title in index.titles]
    for user in users_sorted:
        username = str(user.get("username") or user.get("Name") or "").strip()
        if not username:
            continue
        viewing = user.get("viewing") or user.get("viewing_record") or {}
        events, titles = _user_viewing(viewing)
        allowed_title_keys = user.get("allowed_title_keys")
        blocked_title_keys = user.get("blocked_title_keys") or []
        blocked = {
            str(key)
            for key in (blocked_title_keys if isinstance(blocked_title_keys, list) else [])
        }
        allowed_set = (
            {str(key) for key in allowed_title_keys}
            if isinstance(allowed_title_keys, list)
            else None
        )
        hearts = user.get("hearts") or []
        targets, target_skipped = _target_entries(
            username=username,
            events=events,
            titles=titles,
            index=index,
            library_by_key=library_by_key,
            allowed_title_keys=allowed_title_keys,
            blocked_title_keys=blocked_title_keys,
        )
        for kind in ("movie", "tv"):
            per_kind_skipped[kind]["target_not_in_library"] += target_skipped[
                "skipped_not_in_library"
            ][kind]
            per_kind_skipped[kind]["inaccessible"] += target_skipped[
                "skipped_inaccessible"
            ][kind]
        real_events = [
            event
            for event in events
            if _is_real_event(event)
            and parse_iso_timestamp(event.get("started_at")) > 0
            and _event_title_key(event)
        ]
        user_holiday_stamps: list[float] = []
        if seasonal_variants:
            for event in real_events:
                position = index.index_by_key.get(_event_title_key(event))
                if position is not None and seasonal_flags[position]:
                    user_holiday_stamps.append(
                        parse_iso_timestamp(event.get("started_at"))
                    )
        day_cache: dict[int, dict[str, Any]] = {}
        for target in targets:
            title_key = target["title_key"]
            media_type = target["media_type"]
            cutoff = float(target["cutoff"])
            seen_before = {
                _event_title_key(event)
                for event in real_events
                if parse_iso_timestamp(event.get("started_at")) < cutoff
            }
            if len(seen_before) < 3:
                per_kind_skipped[media_type]["thin_profile"] += 1
                continue
            target_position_index = index.index_by_key[title_key]
            target_added = index.library_added_ts[target_position_index]
            candidate_indices: list[int] = []
            for position in range(index.n):
                candidate_key = str(index.titles[position]["title_key"])
                if index.media_type_by_index[position] != media_type:
                    continue
                if allowed_set is not None and candidate_key not in allowed_set:
                    continue
                if candidate_key in blocked:
                    continue
                if candidate_key == title_key:
                    continue
                if candidate_key in seen_before:
                    continue
                added_ts = index.library_added_ts[position]
                if added_ts <= 0 or added_ts > cutoff:
                    continue
                candidate_indices.append(position)
            candidate_indices.append(target_position_index)
            candidate_indices.sort()
            target_position = candidate_indices.index(target_position_index)
            candidate_keys = [
                str(index.titles[position]["title_key"]) for position in candidate_indices
            ]
            day = int(cutoff // 86400)
            cache = day_cache.get(day)
            if cache is None:
                weights, mood_weights, _watched_count = _profile_weights(
                    index,
                    events,
                    cutoff_ts=cutoff,
                    reference_ts=cutoff,
                )
                signals = index.profile_signals(weights, mood_weights)
                signals["household"] = _household_signal(
                    index,
                    household,
                    username=username,
                    cutoff_ts=cutoff,
                    blocked=blocked,
                )
                baseline_scores = _baseline_scores_for_day(
                    username=username,
                    index=index,
                    events=events,
                    hearts=hearts,
                    cutoff=cutoff,
                    library_by_key=library_by_key,
                    candidates=candidate_dicts,
                )
                season_penalties = seasonality.seasonal_penalties(
                    index.titles, index.facts, cutoff, tz=timezone
                )
                cache = {
                    "signals": signals,
                    "baseline_scores": baseline_scores,
                    "season_penalties": season_penalties,
                }
                day_cache[day] = cache
            signals = cache["signals"]
            recipe_scores, _contributions = _group_score_for_indices(
                signals,
                candidate_indices,
            )
            place_recipe = _place(recipe_scores, target_position)
            if seasonal_variants:
                exempt = any(
                    stamp < cutoff and not seasonality.is_in_season(stamp, tz=timezone)
                    for stamp in user_holiday_stamps
                )
                effective_penalties = (
                    [0.0] * index.n if exempt else cache["season_penalties"]
                )
                seasonal_scores = seasonality.damp_scores(
                    recipe_scores,
                    [effective_penalties[position] for position in candidate_indices],
                )
                place_seasonal = _place(seasonal_scores, target_position)
            else:
                place_seasonal = place_recipe
            baseline_scores = cache["baseline_scores"]
            baseline_vector = [
                float(baseline_scores.get(key, 0.0)) for key in candidate_keys
            ]
            place_today = _place(baseline_vector, target_position)
            row = {
                "username": username,
                "media_type": media_type,
                "first_real_start": float(target["first_real_start"]),
                "candidate_count": len(candidate_indices),
                "place_RECIPE": place_recipe,
                "place_today": place_today,
                "re_added_later": bool(target_added <= 0 or target_added > cutoff),
                "target_added_after_cutoff": bool(target_added > cutoff),
            }
            for variant_name in seasonal_variants:
                row[f"place_{variant_name}"] = place_seasonal
            if include_targets:
                row["title_key"] = title_key
            evaluation_rows.append(row)
            per_kind_targets[media_type] += 1

    movie_rows = [row for row in evaluation_rows if row["media_type"] == "movie"]
    tv_rows = [row for row in evaluation_rows if row["media_type"] == "tv"]

    # A perfect score for chance, a tiny candidate pool or a library with mostly missing
    # added dates is a broken run, not a result. Refuse before building or returning a report.
    median_candidates = _median(
        [float(row["candidate_count"]) for row in evaluation_rows]
    )
    chance_top20 = _chance_summary(evaluation_rows)["top20"]
    refusal_issues: list[str] = []
    if index.n > 0 and missing_added_titles / index.n > REPLAY_MAX_MISSING_ADDED_SHARE:
        refusal_issues.append(
            "most library added dates are missing "
            f"({missing_added_titles} of {index.n} library titles lack library_added_at; "
            f"more than {REPLAY_MAX_MISSING_ADDED_SHARE:.0%} missing)"
        )
    if not evaluation_rows:
        refusal_issues.append(
            "no replay targets were scored (0 targets after thin-profile/access/library skips)"
        )
    elif median_candidates is not None and median_candidates < REPLAY_MIN_MEDIAN_CANDIDATES:
        refusal_issues.append(
            "median candidate count is tiny "
            f"({median_candidates:.1f} candidates per target across {len(evaluation_rows)} targets; "
            f"minimum {REPLAY_MIN_MEDIAN_CANDIDATES})"
        )
    if evaluation_rows and chance_top20 >= len(evaluation_rows) - 1e-9:
        refusal_issues.append(
            "chance top20 is perfect "
            f"({chance_top20} of {len(evaluation_rows)} targets; a perfect score for chance is not a result)"
        )
    if refusal_issues:
        raise V041ReplayRefused(
            "V-041 replay refused (meaningless run): "
            + "; ".join(refusal_issues)
            + ". Counts: "
            + f"library_titles={index.n}, targets={len(evaluation_rows)}, "
            + f"median_candidates={median_candidates if median_candidates is not None else 'none'}, "
            + f"missing_added_dates={missing_added_titles}/{index.n}, "
            + f"chance_top20={chance_top20}/{len(evaluation_rows)}."
        )

    def summary_for(rows: list[dict[str, Any]], kind: str) -> dict[str, Any]:
        skipped_values = per_kind_skipped[kind]
        variants_summary: dict[str, Any] = {
            "today": _aggregate_entries(
                rows,
                variant_name="today",
                bootstrap_samples=bootstrap_samples,
            ),
            "RECIPE": _aggregate_entries(
                rows,
                variant_name="RECIPE",
                bootstrap_samples=bootstrap_samples,
            ),
        }
        for variant_name in seasonal_variants:
            variants_summary[variant_name] = _aggregate_entries(
                rows,
                variant_name=variant_name,
                bootstrap_samples=bootstrap_samples,
            )
        return {
            "targets": len(rows),
            "re_added_later": int(sum(1 for row in rows if row["re_added_later"])),
            "chance": _chance_summary(rows),
            "variants": variants_summary,
            "skipped": {
                "thin_profile": int(skipped_values.get("thin_profile", 0)),
                "target_not_in_library": int(skipped_values.get("target_not_in_library", 0)),
                "inaccessible": int(skipped_values.get("inaccessible", 0)),
            },
        }

    movie_summary = summary_for(movie_rows, "movie")
    tv_summary = summary_for(tv_rows, "tv")
    together_summary = summary_for(evaluation_rows, "movie")
    together_summary["skipped"] = {
        key: int(per_kind_skipped["movie"].get(key, 0) + per_kind_skipped["tv"].get(key, 0))
        for key in ("thin_profile", "target_not_in_library", "inaccessible")
    }
    report: dict[str, Any] = {
        "schema": REPLAY_SCHEMA,
        "exported_at": export.get("generated_at"),
        "library_titles": index.n,
        "library_missing_added_date": missing_added_titles,
        "variants_requested": ["today", "RECIPE", *requested_variants],
        "movie": movie_summary,
        "tv": tv_summary,
        "together": together_summary,
        "sample_sizes": {
            "targets": len(evaluation_rows),
            "movie": len(movie_rows),
            "tv": len(tv_rows),
            "people": len({row["username"] for row in evaluation_rows}),
            "person_weeks": len(
                {
                    (row["username"], int(row["first_real_start"] // 604800))
                    for row in evaluation_rows
                }
            ),
        },
        "people": dict(
            sorted(Counter(row["username"] for row in evaluation_rows).items())
        ),
        "warnings": [],
    }
    if len(evaluation_rows) < 10:
        report["warnings"].append(
            f"Only {len(evaluation_rows)} replay targets; treat differences as direction, not proof."
        )
    if missing_added_titles:
        report["warnings"].append(
            f"{missing_added_titles} library title(s) had no library_added_at and were excluded from replay candidates."
        )
    if include_targets:
        report["targets"] = evaluation_rows
    return report


def evaluate_v041_replay_file(
    path: Path,
    *,
    variants: Sequence[str] = ("RECIPE",),
    bootstrap_samples: int = 4000,
    include_targets: bool = False,
    timezone: Any = None,
) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        export = json.load(handle)
    return evaluate_v041_replay(
        export,
        variants=variants,
        bootstrap_samples=bootstrap_samples,
        include_targets=include_targets,
        timezone=timezone,
    )


__all__ = [
    "REPLAY_MAX_MISSING_ADDED_SHARE",
    "REPLAY_MIN_MEDIAN_CANDIDATES",
    "REPLAY_SCHEMA",
    "V041ReplayRefused",
    "evaluate_v041_replay",
    "evaluate_v041_replay_file",
]
