from __future__ import annotations

from typing import Any

from app.core.services import VanguarrService


MIN_SEPARATE_MEDIA_TYPE_TITLES = 3
TASTE_PROFILES_KEY = "_media_type_taste_profiles"
TASTE_SOURCES_KEY = "media_type_taste_sources"
BASELINE_PROFILE_HISTORY_LIMIT = 40


def _event_timestamp(item: dict[str, Any]) -> float:
    user_data = item.get("UserData") if isinstance(item.get("UserData"), dict) else {}
    return VanguarrService._to_timestamp(user_data.get("LastPlayedDate") or item.get("LastPlayedDate"))


def _baseline_build_profile(
    username: str,
    history: list[dict[str, Any]],
    hearts: list[dict[str, Any]],
) -> dict[str, Any]:
    ordered = sorted(
        [item for item in history if isinstance(item, dict)],
        key=lambda item: (
            -_event_timestamp(item),
            str(item.get("SeriesName") or item.get("Name") or "").casefold(),
            str(item.get("Type") or ""),
        ),
    )
    summary = VanguarrService._build_profile_history_context(
        ordered[:BASELINE_PROFILE_HISTORY_LIMIT],
        favorite_items=hearts,
    )
    return VanguarrService._build_profile_payload(username, summary)


def _baseline_rank_candidates(
    profile_summary: dict[str, Any],
    candidates: list[dict[str, Any]],
) -> list[tuple[dict[str, Any], float]]:
    ranked = VanguarrService._rank_candidate_pool(candidates, profile_summary=profile_summary)
    return [
        (
            candidate,
            float(candidate.get("recommendation_features", {}).get("deterministic_score") or 0.0),
        )
        for candidate in ranked
    ]


def _media_type(item: dict[str, Any]) -> str | None:
    media_type = VanguarrService._map_history_media_type(item.get("Type"))
    if media_type in {"movie", "tv"}:
        return media_type
    return None


def _distinct_title_count(history: list[dict[str, Any]]) -> int:
    titles: set[tuple[str, str]] = set()
    for item in history:
        media_type = _media_type(item)
        if media_type is None:
            continue
        title = VanguarrService._seed_title(item, media_type).strip().casefold()
        if title:
            titles.add((media_type, title))
    return len(titles)


def build_separate_tastes_profile(
    username: str,
    history: list[dict[str, Any]],
    hearts: list[dict[str, Any]],
    *,
    min_titles: int = MIN_SEPARATE_MEDIA_TYPE_TITLES,
    profile_builder: Any = None,
) -> dict[str, Any]:
    """Build a joint profile plus per-media-type profiles when each side is thick enough.

    A side with fewer than `min_titles` distinct watched titles is treated as thin and
    falls back to the joint profile for that media type.
    """

    builder = profile_builder or _baseline_build_profile
    joint_profile = builder(username, history, hearts)
    taste_profiles: dict[str, dict[str, Any] | None] = {}
    taste_sources: dict[str, str] = {}
    for media_type in ("movie", "tv"):
        type_history = [item for item in history if _media_type(item) == media_type]
        type_hearts = [item for item in hearts if _media_type(item) == media_type]
        if _distinct_title_count(type_history) >= max(1, int(min_titles)):
            type_profile = builder(username, type_history, type_hearts)
            if type_profile.get("primary_genres") or type_profile.get("top_genres"):
                taste_profiles[media_type] = type_profile
                taste_sources[media_type] = "separate"
                continue
        taste_profiles[media_type] = None
        taste_sources[media_type] = "joint"

    profile = dict(joint_profile)
    profile[TASTE_PROFILES_KEY] = taste_profiles
    profile[TASTE_SOURCES_KEY] = taste_sources
    return profile


def rank_separate_tastes_candidates(
    profile_summary: dict[str, Any],
    candidates: list[dict[str, Any]],
) -> list[tuple[dict[str, Any], float]]:
    taste_profiles = profile_summary.get(TASTE_PROFILES_KEY)
    profiles = taste_profiles if isinstance(taste_profiles, dict) else {}
    scored: list[tuple[dict[str, Any], float]] = []
    handled_types: set[str] = set()
    for media_type in ("movie", "tv"):
        type_candidates = [
            candidate
            for candidate in candidates
            if str(candidate.get("media_type") or "") == media_type
        ]
        if not type_candidates:
            continue
        handled_types.add(media_type)
        type_profile = profiles.get(media_type)
        active_profile = type_profile if isinstance(type_profile, dict) else profile_summary
        scored.extend(_baseline_rank_candidates(active_profile, type_candidates))
    remaining = [
        candidate
        for candidate in candidates
        if str(candidate.get("media_type") or "") not in handled_types
    ]
    if remaining:
        scored.extend(_baseline_rank_candidates(profile_summary, remaining))
    return scored
