from __future__ import annotations

from copy import deepcopy
import math
from typing import Any

from app.core.v040_candidates import (
    CANDIDATE_SOURCES,
    _parse_timestamp,
    candidate_identity,
    candidate_pick_sources,
    candidate_source_scores,
    history_identity,
    zscore_source_scores,
)


DEFAULT_RIDGE_STRENGTH = 5.0
FIT_NEGATIVE_SAMPLE = 80
FIT_MIN_TITLES_PER_TYPE = 4
MIN_FIT_SAMPLES_PER_TYPE = 12
MIN_FIT_PERIODS = 2


def equal_weights(feature_names: tuple[str, ...] = CANDIDATE_SOURCES) -> dict[str, float]:
    weight = 1.0 / len(feature_names)
    return {name: weight for name in feature_names}


def _rank_with_source_scores(
    candidates: list[dict[str, Any]],
    source_scores: dict[tuple[str, str], dict[str, float]],
    weights_by_media_type: dict[str, dict[str, float]] | None = None,
    fit_info_by_media_type: dict[str, dict[str, Any]] | None = None,
) -> list[tuple[dict[str, Any], float]]:
    # Normalise separately per media type so movies and shows keep their own scales.
    normalized: dict[tuple[str, str], dict[str, float]] = {}
    for media_type in ("movie", "tv"):
        subset = {
            identity: row
            for identity, row in source_scores.items()
            if identity[0] == media_type
        }
        normalized.update(zscore_source_scores(subset))

    ranked: list[tuple[dict[str, Any], float]] = []
    for candidate in candidates:
        identity = candidate_identity(candidate)
        raw_sources = source_scores.get(identity, {source: 0.0 for source in CANDIDATE_SOURCES})
        z_sources = normalized.get(identity, {source: 0.0 for source in CANDIDATE_SOURCES})
        if weights_by_media_type is not None:
            weights = weights_by_media_type.get(identity[0], {})
        else:
            weights = equal_weights()
        breakdown = {
            source: round(float(weights.get(source, 0.0)) * float(z_sources.get(source, 0.0)), 9)
            for source in CANDIDATE_SOURCES
        }
        score = round(sum(breakdown.values()), 9)
        updated = deepcopy(candidate)
        features = updated.setdefault("recommendation_features", {})
        if not isinstance(features, dict):
            features = {}
            updated["recommendation_features"] = features
        features["deterministic_score"] = score
        features["score_breakdown"] = breakdown
        features["v040_source_scores"] = {
            source: round(float(raw_sources.get(source, 0.0) or 0.0), 9)
            for source in CANDIDATE_SOURCES
        }
        features["v040_source_z_scores"] = {
            source: round(float(z_sources.get(source, 0.0) or 0.0), 9)
            for source in CANDIDATE_SOURCES
        }
        features["v040_source_weights"] = {
            source: round(float(weights.get(source, 0.0)), 9) for source in CANDIDATE_SOURCES
        }
        features["v040_pick_sources"] = candidate_pick_sources(raw_sources)
        if fit_info_by_media_type is not None:
            features["v040_fit"] = deepcopy(fit_info_by_media_type.get(identity[0], {}))
        ranked.append((updated, score))
    ranked.sort(
        key=lambda pair: (
            -pair[1],
            str(pair[0].get("media_type") or ""),
            str(pair[0].get("title") or "").casefold(),
        )
    )
    return ranked


def rank_part3_candidate_sources(
    profile_summary: dict[str, Any],
    candidates: list[dict[str, Any]],
    context: dict[str, Any] | None = None,
) -> list[tuple[dict[str, Any], float]]:
    del profile_summary
    source_scores = candidate_source_scores(candidates, context=context or {})
    return _rank_with_source_scores(candidates, source_scores)


def rank_part3_candidates(
    profile_summary: dict[str, Any],
    candidates: list[dict[str, Any]],
) -> list[tuple[dict[str, Any], float]]:
    del profile_summary
    source_scores = candidate_source_scores(candidates, context={})
    return _rank_with_source_scores(candidates, source_scores)


def rank_part3_ablated(
    profile_summary: dict[str, Any],
    candidates: list[dict[str, Any]],
    context: dict[str, Any] | None,
    *,
    dropped_source: str,
) -> list[tuple[dict[str, Any], float]]:
    del profile_summary
    if dropped_source not in CANDIDATE_SOURCES:
        raise ValueError(f"Unknown candidate source for ablation: {dropped_source}")
    source_scores = candidate_source_scores(candidates, context=context or {})
    active_sources = [source for source in CANDIDATE_SOURCES if source != dropped_source]
    weight = 1.0 / len(active_sources)
    weights_by_media_type = {
        media_type: {
            source: (0.0 if source == dropped_source else weight)
            for source in CANDIDATE_SOURCES
        }
        for media_type in ("movie", "tv")
    }
    ranked = _rank_with_source_scores(
        candidates,
        source_scores,
        weights_by_media_type=weights_by_media_type,
    )
    for candidate, _score in ranked:
        features = candidate.setdefault("recommendation_features", {})
        features["v040_ablation_dropped"] = dropped_source
    return ranked


def make_part3_ablation_ranker(dropped_source: str) -> tuple[
    Any,
    Any,
]:
    def rank_context(
        profile_summary: dict[str, Any],
        candidates: list[dict[str, Any]],
        context: dict[str, Any] | None = None,
    ) -> list[tuple[dict[str, Any], float]]:
        return rank_part3_ablated(
            profile_summary,
            candidates,
            context,
            dropped_source=dropped_source,
        )

    def rank_default(
        profile_summary: dict[str, Any],
        candidates: list[dict[str, Any]],
    ) -> list[tuple[dict[str, Any], float]]:
        return rank_context(profile_summary, candidates, context={})

    return rank_default, rank_context


def _solve_linear_system(matrix: list[list[float]], vector: list[float]) -> list[float]:
    size = len(vector)
    augmented = [
        [float(matrix[row][column]) for column in range(size)] + [float(vector[row])]
        for row in range(size)
    ]
    for column in range(size):
        pivot_row = max(range(column, size), key=lambda row: abs(augmented[row][column]))
        if abs(augmented[pivot_row][column]) < 1e-12:
            return [0.0] * size
        if pivot_row != column:
            augmented[column], augmented[pivot_row] = augmented[pivot_row], augmented[column]
        pivot = augmented[column][column]
        for index in range(column, size + 1):
            augmented[column][index] /= pivot
        for row in range(size):
            if row == column:
                continue
            factor = augmented[row][column]
            if factor == 0:
                continue
            for index in range(column, size + 1):
                augmented[row][index] -= factor * augmented[column][index]
    return [augmented[row][size] for row in range(size)]


def fit_weights_from_samples(
    samples: list[tuple[dict[str, float], float]],
    *,
    feature_names: tuple[str, ...] = CANDIDATE_SOURCES,
    ridge_strength: float = DEFAULT_RIDGE_STRENGTH,
) -> dict[str, float]:
    """Fit non-negative source weights, shrinking them toward equal weights."""

    equal = equal_weights(feature_names)
    usable = [
        (features, float(target))
        for features, target in samples
        if isinstance(features, dict) and math.isfinite(float(target))
    ]
    if not usable:
        return equal
    count = len(feature_names)
    prior = 1.0 / count
    matrix = [[0.0] * count for _ in range(count)]
    vector = [0.0] * count
    for features, target in usable:
        row = [float(features.get(name, 0.0) or 0.0) for name in feature_names]
        for left in range(count):
            vector[left] += row[left] * target
            for right in range(count):
                matrix[left][right] += row[left] * row[right]
    penalty = max(0.0, float(ridge_strength))
    for index in range(count):
        matrix[index][index] += penalty
        vector[index] += penalty * prior
    solution = _solve_linear_system(matrix, vector)
    weights = {name: max(0.0, float(solution[index])) for index, name in enumerate(feature_names)}
    total = sum(weights.values())
    if total <= 1e-12:
        return equal
    return {name: value / total for name, value in weights.items()}


def _history_when(item: dict[str, Any]) -> float:
    user_data = item.get("UserData") if isinstance(item.get("UserData"), dict) else {}
    return _parse_timestamp(user_data.get("LastPlayedDate") or item.get("LastPlayedDate"))


def _enjoyment_entry(value: Any) -> float | None:
    if isinstance(value, (int, float)):
        return max(0.0, min(1.0, float(value)))
    if isinstance(value, dict):
        for key in ("share_watched", "finished_share", "share_finished", "finished", "enjoyment", "score"):
            if key in value:
                number = _enjoyment_entry(value.get(key))
                if number is not None:
                    return number
    return None


def _enjoyment_lookup(context: dict[str, Any]) -> dict[tuple[str, str], float]:
    lookup: dict[tuple[str, str], float] = {}
    raw_sources: list[Any] = []
    for key in ("enjoyment", "viewing_record", "liking"):
        if context.get(key) is not None:
            raw_sources.append(context.get(key))
    username = str(context.get("username") or "").casefold()
    for user in context.get("users") if isinstance(context.get("users"), list) else []:
        if not isinstance(user, dict):
            continue
        name = str(user.get("username") or user.get("Name") or "").casefold()
        if name != username:
            continue
        for key in ("enjoyment", "viewing_record", "liking"):
            if user.get(key) is not None:
                raw_sources.append(user.get(key))
    for raw in raw_sources:
        if isinstance(raw, dict):
            for key, value in raw.items():
                score = _enjoyment_entry(value)
                if score is None:
                    continue
                if isinstance(key, (tuple, list)) and len(key) == 2:
                    identity = (str(key[0]), str(key[1]).casefold())
                elif ":" in str(key):
                    media_type, title = str(key).split(":", 1)
                    identity = (media_type.strip().casefold(), title.strip().casefold())
                else:
                    identity = ("", str(key).strip().casefold())
                lookup[identity] = score
        elif isinstance(raw, list):
            for row in raw:
                if not isinstance(row, dict):
                    continue
                identity_value = row.get("identity")
                if isinstance(identity_value, (tuple, list)) and len(identity_value) == 2:
                    identity = (str(identity_value[0]), str(identity_value[1]).casefold())
                else:
                    media_type = str(row.get("media_type") or "")
                    title = str(row.get("title") or "")
                    if not title:
                        continue
                    identity = (media_type, title.casefold())
                score = _enjoyment_entry(row)
                if score is not None:
                    lookup[identity] = score
    return lookup


def _lookup_enjoyment(
    lookup: dict[tuple[str, str], float],
    identity: tuple[str, str],
) -> tuple[float | None, bool]:
    if identity in lookup:
        return lookup[identity], True
    fallback = lookup.get(("", identity[1]))
    if fallback is not None:
        return fallback, True
    return None, False


def _blocks_by_first_play(
    history: list[dict[str, Any]],
    media_type: str,
) -> tuple[
    list[list[tuple[str, str]]],
    dict[tuple[str, str], float],
    dict[tuple[str, str], list[dict[str, Any]]],
]:
    first: dict[tuple[str, str], float] = {}
    items: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for item in history:
        if not isinstance(item, dict):
            continue
        identity = history_identity(item)
        if identity is None or identity[0] != media_type:
            continue
        stamp = _history_when(item)
        if stamp > 0:
            first[identity] = min(first.get(identity, float("inf")), stamp)
        else:
            first.setdefault(identity, 0.0)
        items.setdefault(identity, []).append(item)
    identities = sorted(first, key=lambda identity: (first[identity], identity[1]))
    if len(identities) < FIT_MIN_TITLES_PER_TYPE:
        return [], first, items
    block_count = 3 if len(identities) >= 6 else 2
    blocks: list[list[tuple[str, str]]] = []
    size = max(1, len(identities) // block_count)
    for index in range(block_count):
        start = index * size
        end = len(identities) if index == block_count - 1 else start + size
        blocks.append(identities[start:end])
    return [block for block in blocks if block], first, items


def _fit_samples_for_media_type(
    context: dict[str, Any],
    media_type: str,
    candidates: list[dict[str, Any]],
) -> tuple[list[tuple[dict[str, float], float]], int, str]:
    history = context.get("history") if isinstance(context.get("history"), list) else []
    blocks, first, items_by_identity = _blocks_by_first_play(history, media_type)
    if len(blocks) < 2:
        return [], 0, "insufficient_history"
    enjoyment = _enjoyment_lookup(context)
    hearts = context.get("hearts") if isinstance(context.get("hearts"), list) else []
    media_candidates = [
        candidate
        for candidate in candidates
        if str(candidate.get("media_type") or "") == media_type
    ]
    media_candidates.sort(
        key=lambda candidate: (
            str(candidate.get("title") or "").casefold(),
            int(candidate.get("media_id") or 0),
        )
    )
    samples: list[tuple[dict[str, float], float]] = []
    target_mode = "watched_fallback"
    periods_used = 0
    for block_index in range(1, len(blocks)):
        heldout = set(blocks[block_index])
        liked_ids: set[tuple[str, str]] = set()
        for block in blocks[:block_index]:
            liked_ids.update(block)
        liked_items: list[dict[str, Any]] = []
        for identity in liked_ids:
            liked_items.extend(items_by_identity.get(identity, []))
        if not liked_items or not heldout:
            continue
        cutoff = min(first.get(identity, 0.0) for identity in heldout)
        if cutoff <= 0:
            continue
        pool = [
            candidate
            for candidate in media_candidates
            if candidate_identity(candidate) not in liked_ids
            and (
                float(candidate.get("_library_added_at") or 0.0) <= cutoff
                or float(candidate.get("_library_added_at") or 0.0) <= 0
            )
        ]
        positives = [candidate for candidate in pool if candidate_identity(candidate) in heldout]
        if not positives:
            continue
        negatives = [
            candidate
            for candidate in pool
            if candidate_identity(candidate) not in heldout
        ][:FIT_NEGATIVE_SAMPLE]
        sample_pool = positives + negatives
        pseudo_context = dict(context)
        pseudo_context["history"] = liked_items
        pseudo_context["hearts"] = [
            item
            for item in hearts
            if isinstance(item, dict)
            and history_identity(item) in liked_ids
        ]
        pseudo_context["cutoff"] = cutoff
        raw_scores = candidate_source_scores(sample_pool, context=pseudo_context)
        normalized = zscore_source_scores(raw_scores)
        for candidate in sample_pool:
            identity = candidate_identity(candidate)
            is_watched = identity in heldout
            enjoyment_value, has_enjoyment = _lookup_enjoyment(enjoyment, identity)
            if has_enjoyment and enjoyment_value is not None:
                target = enjoyment_value
                target_mode = "enjoyment"
            else:
                target = 1.0 if is_watched else 0.0
            feature_row = normalized.get(identity, {source: 0.0 for source in CANDIDATE_SOURCES})
            samples.append((feature_row, target))
        periods_used += 1
    return samples, periods_used, target_mode


def fit_ranking_weights(
    context: dict[str, Any],
    candidates: list[dict[str, Any]] | None = None,
    *,
    ridge_strength: float = DEFAULT_RIDGE_STRENGTH,
) -> dict[str, dict[str, Any]]:
    library_candidates = (
        candidates
        if candidates is not None
        else (
            context.get("library_candidates")
            if isinstance(context.get("library_candidates"), list)
            else []
        )
    )
    results: dict[str, dict[str, Any]] = {}
    for media_type in ("movie", "tv"):
        samples, periods, target_mode = _fit_samples_for_media_type(
            context,
            media_type,
            library_candidates or [],
        )
        enough_data = (
            periods >= MIN_FIT_PERIODS and len(samples) >= MIN_FIT_SAMPLES_PER_TYPE
        )
        weights = (
            fit_weights_from_samples(samples, ridge_strength=ridge_strength)
            if enough_data
            else equal_weights()
        )
        results[media_type] = {
            "weights": weights,
            "samples": len(samples),
            "periods": periods,
            "target_mode": target_mode,
            "fit_used": enough_data,
            "ridge_strength": float(ridge_strength),
            "shrinkage_target": equal_weights(),
        }
    return results


def rank_part4_candidate_ranking(
    profile_summary: dict[str, Any],
    candidates: list[dict[str, Any]],
    context: dict[str, Any] | None = None,
) -> list[tuple[dict[str, Any], float]]:
    del profile_summary
    effective_context = context or {}
    source_scores = candidate_source_scores(candidates, context=effective_context)
    fit_candidates = (
        effective_context.get("library_candidates")
        if isinstance(effective_context.get("library_candidates"), list)
        else candidates
    )
    fit_info = fit_ranking_weights(effective_context, candidates=fit_candidates)
    weights_by_media_type = {
        media_type: dict(info.get("weights") or equal_weights())
        for media_type, info in fit_info.items()
    }
    return _rank_with_source_scores(
        candidates,
        source_scores,
        weights_by_media_type=weights_by_media_type,
        fit_info_by_media_type=fit_info,
    )


def rank_part4_candidates(
    profile_summary: dict[str, Any],
    candidates: list[dict[str, Any]],
) -> list[tuple[dict[str, Any], float]]:
    return rank_part4_candidate_ranking(profile_summary, candidates, context={})


def _source_scores_from_context(
    candidates: list[dict[str, Any]],
    context: dict[str, Any],
) -> dict[tuple[str, str], dict[str, float]]:
    return candidate_source_scores(candidates, context=context)


__all__ = [
    "CANDIDATE_SOURCES",
    "DEFAULT_RIDGE_STRENGTH",
    "equal_weights",
    "fit_ranking_weights",
    "fit_weights_from_samples",
    "make_part3_ablation_ranker",
    "rank_part3_ablated",
    "rank_part3_candidate_sources",
    "rank_part3_candidates",
    "rank_part4_candidate_ranking",
    "rank_part4_candidates",
]
