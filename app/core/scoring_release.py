from __future__ import annotations

from copy import deepcopy
import math
from typing import Any

from app.core.settings import PRODUCTION_SCORING_VERSIONS
from app.core.v040_candidates import (
    CANDIDATE_SOURCES,
    candidate_identity,
    candidate_pick_sources,
    candidate_source_scores,
    zscore_source_scores,
)
from app.core.services import VanguarrService


V040_MOVIES_SCORING_VERSION = "v040_movies_part3"
DEFAULT_SCORING_VERSION = "baseline"


def _equal_source_weights() -> dict[str, float]:
    weight = 1.0 / len(CANDIDATE_SOURCES)
    return {source: weight for source in CANDIDATE_SOURCES}


def _baseline_annotation_key(candidate: dict[str, Any]) -> tuple[Any, ...]:
    return (
        -float(candidate.get("recommendation_features", {}).get("deterministic_score") or 0.0),
        -float(candidate.get("rating") or 0.0),
        -float(candidate.get("vote_count") or 0.0),
        str(candidate.get("title") or "").lower(),
    )


def _sorted_scored(
    candidates: list[dict[str, Any]],
) -> list[tuple[dict[str, Any], float]]:
    ranked = [
        (
            candidate,
            float(
                candidate.get("recommendation_features", {}).get("deterministic_score")
                or 0.0
            ),
        )
        for candidate in candidates
    ]
    ranked.sort(key=lambda pair: (_baseline_annotation_key(pair[0]), pair[0].get("media_id") or 0))
    return ranked


def apply_part3_movie_scores(
    movie_candidates: list[dict[str, Any]],
    *,
    context: dict[str, Any],
    baseline_candidates: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    if not movie_candidates:
        return []
    baseline_by_identity = {
        candidate_identity(candidate): candidate
        for candidate in (baseline_candidates or movie_candidates)
    }
    source_scores = candidate_source_scores(movie_candidates, context=context)
    normalized = zscore_source_scores(source_scores)
    weights = _equal_source_weights()
    updated: list[dict[str, Any]] = []
    for candidate in movie_candidates:
        identity = candidate_identity(candidate)
        base = baseline_by_identity.get(identity, candidate)
        annotated = deepcopy(base)
        features = annotated.setdefault("recommendation_features", {})
        if not isinstance(features, dict):
            features = {}
            annotated["recommendation_features"] = features
        raw_sources = source_scores.get(
            identity, {source: 0.0 for source in CANDIDATE_SOURCES}
        )
        z_sources = normalized.get(
            identity, {source: 0.0 for source in CANDIDATE_SOURCES}
        )
        breakdown = {
            source: round(float(weights[source]) * float(z_sources.get(source, 0.0)), 6)
            for source in CANDIDATE_SOURCES
        }
        ranking_score = round(sum(breakdown.values()), 9)
        display_score = round(1.0 / (1.0 + math.exp(-ranking_score)), 3)
        previous_score = features.get("deterministic_score")
        if previous_score is not None:
            features["baseline_deterministic_score"] = previous_score
        previous_breakdown = features.get("score_breakdown")
        if isinstance(previous_breakdown, dict):
            features["baseline_score_breakdown"] = previous_breakdown
        features["deterministic_score"] = display_score
        features["score_breakdown"] = {
            source: round(float(value), 3) for source, value in breakdown.items()
        }
        features["v040_score_breakdown"] = breakdown
        features["v040_ranking_score"] = ranking_score
        features["v040_display_score"] = display_score
        features["v040_source_scores"] = {
            source: round(float(raw_sources.get(source, 0.0) or 0.0), 9)
            for source in CANDIDATE_SOURCES
        }
        features["v040_source_z_scores"] = {
            source: round(float(z_sources.get(source, 0.0) or 0.0), 9)
            for source in CANDIDATE_SOURCES
        }
        features["v040_source_weights"] = {
            source: round(float(weights[source]), 9) for source in CANDIDATE_SOURCES
        }
        features["v040_pick_sources"] = candidate_pick_sources(raw_sources)
        updated.append(annotated)
    updated.sort(key=_baseline_annotation_key)
    return updated


def rank_candidates_for_version(
    candidates: list[dict[str, Any]],
    *,
    profile_summary: dict[str, Any],
    scoring_version: str = DEFAULT_SCORING_VERSION,
    scoring_context: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    version = str(scoring_version or DEFAULT_SCORING_VERSION).strip().lower()
    if version not in PRODUCTION_SCORING_VERSIONS:
        version = DEFAULT_SCORING_VERSION
    if version == DEFAULT_SCORING_VERSION:
        return VanguarrService._rank_candidate_pool(
            candidates,
            profile_summary=profile_summary,
        )

    annotated = [
        VanguarrService._annotate_candidate(candidate, profile_summary=profile_summary)
        for candidate in candidates
    ]
    movies = [
        candidate for candidate in annotated if str(candidate.get("media_type") or "") == "movie"
    ]
    shows = [
        candidate for candidate in annotated if str(candidate.get("media_type") or "") != "movie"
    ]
    movie_scored = apply_part3_movie_scores(
        movies,
        context=scoring_context or {},
        baseline_candidates=movies,
    )
    combined = movie_scored + shows
    expanded = [
        pair for candidate in combined for pair in [(candidate, float(candidate["recommendation_features"]["deterministic_score"]))]
    ]
    expanded.sort(
        key=lambda pair: (
            -pair[1],
            -float(pair[0].get("rating") or 0.0),
            -float(pair[0].get("vote_count") or 0.0),
            str(pair[0].get("title") or "").lower(),
        )
    )
    return [candidate for candidate, _score in expanded]


def rank_first_release_candidates(
    profile_summary: dict[str, Any],
    candidates: list[dict[str, Any]],
    context: dict[str, Any] | None = None,
) -> list[tuple[dict[str, Any], float]]:
    ranked = rank_candidates_for_version(
        candidates,
        profile_summary=profile_summary,
        scoring_version=V040_MOVIES_SCORING_VERSION,
        scoring_context=context,
    )
    return [
        (
            candidate,
            float(
                candidate.get("recommendation_features", {}).get("deterministic_score")
                or 0.0
            ),
        )
        for candidate in ranked
    ]


def rank_first_release_candidates_default(
    profile_summary: dict[str, Any],
    candidates: list[dict[str, Any]],
) -> list[tuple[dict[str, Any], float]]:
    return rank_first_release_candidates(profile_summary, candidates, context={})


def build_scoring_context(
    *,
    username: str,
    history: list[dict[str, Any]],
    hearts: list[dict[str, Any]],
    candidate_pool: list[dict[str, Any]],
    peer_profiles: list[dict[str, Any]] | None = None,
    cutoff: float | None = None,
) -> dict[str, Any]:
    metadata: dict[str, dict[str, Any]] = {}
    for candidate in candidate_pool:
        details = candidate.get("tmdb_details")
        if not isinstance(details, dict) or not details:
            continue
        external_ids = candidate.get("external_ids")
        external_ids = external_ids if isinstance(external_ids, dict) else {}
        tmdb_key = external_ids.get("tmdb") or candidate.get("media_id")
        if tmdb_key in (None, ""):
            continue
        entry = dict(details)
        entry.setdefault("tmdb", str(tmdb_key))
        metadata[str(tmdb_key)] = entry
    for item in history:
        details = item.get("tmdb_details") if isinstance(item, dict) else None
        if not isinstance(details, dict) or not details:
            continue
        provider = item.get("ProviderIds") if isinstance(item.get("ProviderIds"), dict) else {}
        tmdb_key = provider.get("Tmdb")
        if tmdb_key in (None, ""):
            continue
        entry = dict(details)
        entry.setdefault("tmdb", str(tmdb_key))
        metadata[str(tmdb_key)] = entry
    return {
        "username": username,
        "history": history,
        "hearts": hearts,
        "cutoff": cutoff,
        "users": peer_profiles or [],
        "metadata": metadata,
        "movielens": None,
        "library_candidates": candidate_pool,
    }


def household_profiles_from_store(profile_store: Any, *, current_username: str) -> list[dict[str, Any]]:
    users: list[dict[str, Any]] = []
    try:
        names = profile_store.list_profiles()
    except Exception:
        return users
    for name in names:
        if str(name).strip().casefold() == str(current_username).strip().casefold():
            continue
        try:
            payload = profile_store.read_payload(name)
        except Exception:
            continue
        if not isinstance(payload, dict):
            continue
        history_items: list[dict[str, Any]] = []
        seen: set[tuple[str, str]] = set()
        for field in ("top_titles", "repeat_titles", "recent_momentum", "favorite_titles"):
            entries = payload.get(field)
            if not isinstance(entries, list):
                continue
            for entry in entries:
                if not isinstance(entry, dict):
                    continue
                title = str(entry.get("title") or entry.get("name") or "").strip()
                if not title:
                    continue
                media_type = str(entry.get("media_type") or "").strip().lower()
                if media_type not in {"movie", "tv"}:
                    continue
                key = (media_type, title.casefold())
                if key in seen:
                    continue
                seen.add(key)
                if media_type == "tv":
                    history_items.append(
                        {
                            "Name": f"{title} episode",
                            "SeriesName": title,
                            "Type": "Episode",
                        }
                    )
                else:
                    history_items.append({"Name": title, "Type": "Movie"})
        if history_items:
            users.append({"username": str(name), "history": history_items})
    return users


__all__ = [
    "DEFAULT_SCORING_VERSION",
    "V040_MOVIES_SCORING_VERSION",
    "apply_part3_movie_scores",
    "build_scoring_context",
    "household_profiles_from_store",
    "rank_candidates_for_version",
    "rank_first_release_candidates",
    "rank_first_release_candidates_default",
]
