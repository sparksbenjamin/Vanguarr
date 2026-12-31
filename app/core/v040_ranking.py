from __future__ import annotations

from copy import deepcopy
from typing import Any

from app.core.v040_candidates import (
    CANDIDATE_SOURCES,
    candidate_identity,
    candidate_pick_sources,
    candidate_source_scores,
    zscore_source_scores,
)


def _rank_with_source_scores(
    candidates: list[dict[str, Any]],
    source_scores: dict[tuple[str, str], dict[str, float]],
    weights_by_media_type: dict[str, dict[str, float]] | None = None,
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
            weights = {source: 1.0 / len(CANDIDATE_SOURCES) for source in CANDIDATE_SOURCES}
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


def _source_scores_from_context(
    candidates: list[dict[str, Any]],
    context: dict[str, Any],
) -> dict[tuple[str, str], dict[str, float]]:
    return candidate_source_scores(candidates, context=context)


__all__ = [
    "CANDIDATE_SOURCES",
    "_rank_with_source_scores",
    "_source_scores_from_context",
    "rank_part3_candidate_sources",
    "rank_part3_candidates",
]
