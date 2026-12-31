from __future__ import annotations

from typing import Any

from app.core.genre_vocab import (
    canonicalize_candidate,
    canonicalize_history_item,
    canonicalize_profile_genres,
)
from app.core.scoring_history import DEFAULT_HALF_LIFE_DAYS, build_full_history_decayed_profile
from app.core.scoring_tastes import (
    _baseline_build_profile,
    _baseline_rank_candidates,
    build_separate_tastes_profile,
    rank_separate_tastes_candidates,
)


def _canonical_history(history: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [canonicalize_history_item(item) for item in history if isinstance(item, dict)]


def _canonical_hearts(hearts: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [canonicalize_history_item(item) for item in hearts if isinstance(item, dict)]


def _canonical_candidates(candidates: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [canonicalize_candidate(candidate) for candidate in candidates]


def _canonical_baseline_builder(
    username: str,
    history: list[dict[str, Any]],
    hearts: list[dict[str, Any]],
) -> dict[str, Any]:
    return canonicalize_profile_genres(_baseline_build_profile(username, history, hearts))


def _canonical_decayed_builder(half_life_days: int):
    def builder(
        username: str,
        history: list[dict[str, Any]],
        hearts: list[dict[str, Any]],
    ) -> dict[str, Any]:
        profile = build_full_history_decayed_profile(
            username,
            history,
            hearts,
            half_life_days=half_life_days,
        )
        return canonicalize_profile_genres(profile)

    return builder


def build_combo_1_2(
    username: str,
    history: list[dict[str, Any]],
    hearts: list[dict[str, Any]],
    *,
    half_life_days: int = DEFAULT_HALF_LIFE_DAYS,
) -> dict[str, Any]:
    profile = build_full_history_decayed_profile(
        username,
        _canonical_history(history),
        _canonical_hearts(hearts),
        half_life_days=half_life_days,
    )
    return canonicalize_profile_genres(profile)


def rank_combo_1_2(
    profile_summary: dict[str, Any],
    candidates: list[dict[str, Any]],
) -> list[tuple[dict[str, Any], float]]:
    return _baseline_rank_candidates(profile_summary, _canonical_candidates(candidates))


def build_combo_1_3(
    username: str,
    history: list[dict[str, Any]],
    hearts: list[dict[str, Any]],
) -> dict[str, Any]:
    return build_separate_tastes_profile(
        username,
        _canonical_history(history),
        _canonical_hearts(hearts),
        profile_builder=_canonical_baseline_builder,
    )


def rank_combo_1_3(
    profile_summary: dict[str, Any],
    candidates: list[dict[str, Any]],
) -> list[tuple[dict[str, Any], float]]:
    return rank_separate_tastes_candidates(profile_summary, _canonical_candidates(candidates))


def build_combo_1_2_3(
    username: str,
    history: list[dict[str, Any]],
    hearts: list[dict[str, Any]],
    *,
    half_life_days: int = DEFAULT_HALF_LIFE_DAYS,
) -> dict[str, Any]:
    return build_separate_tastes_profile(
        username,
        _canonical_history(history),
        _canonical_hearts(hearts),
        profile_builder=_canonical_decayed_builder(half_life_days),
    )


def rank_combo_1_2_3(
    profile_summary: dict[str, Any],
    candidates: list[dict[str, Any]],
) -> list[tuple[dict[str, Any], float]]:
    return rank_separate_tastes_candidates(profile_summary, _canonical_candidates(candidates))
