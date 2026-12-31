from __future__ import annotations

import os
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable

# Keep the offline judge from triggering LiteLLM's model-cost fetch on import.
os.environ.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")

from app.core.genre_vocab import canonical_genre, canonical_genres
from app.core.scoring_composites import (
    build_combo_1_2,
    build_combo_1_2_3,
    build_combo_1_3,
    rank_combo_1_2,
    rank_combo_1_2_3,
    rank_combo_1_3,
)
from app.core.scoring_distinctiveness import (
    build_distinctiveness_profile,
    rank_distinctiveness_candidates,
)
from app.core.scoring_history import build_full_history_decayed_profile, DEFAULT_HALF_LIFE_DAYS
from app.core.scoring_tastes import build_separate_tastes_profile, rank_separate_tastes_candidates
from app.core.v040_candidates import CANDIDATE_SOURCES
from app.core.v040_ranking import (
    make_part3_ablation_ranker,
    rank_part3_candidate_sources,
    rank_part3_candidates,
    rank_part4_candidate_ranking,
    rank_part4_candidates,
)
from app.core.scoring_release import (
    rank_first_release_candidates,
    rank_first_release_candidates_default,
)
from app.core.v041_scoring import (
    rank_recipe_default,
    rank_recipe_seasonal_default,
    score_recipe_for_judge_context,
    score_recipe_for_judge_context_seasonal,
)
from app.core.services import VanguarrService


# Current production defaults frozen for the judge baseline.
BASELINE_PROFILE_HISTORY_LIMIT = 40


def parse_timestamp(value: Any) -> float:
    text = str(value or "").strip()
    if not text:
        return 0.0
    normalized = text.replace("Z", "+00:00")
    normalized = re.sub(r"(\.\d{6})\d+", r"\1", normalized)
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return 0.0
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def _sort_history_newest_first(history: list[dict[str, Any]]) -> list[dict[str, Any]]:
    def key(item: tuple[int, dict[str, Any]]) -> tuple[float, str, str, int]:
        index, raw = item
        stamp = _event_timestamp(raw)
        title = str(raw.get("SeriesName") or raw.get("Name") or "").casefold()
        return (-stamp, title, str(raw.get("Type") or ""), index)

    return [item for _index, item in sorted(enumerate(history), key=key)]


def _event_timestamp(item: dict[str, Any]) -> float:
    user_data = item.get("UserData") if isinstance(item.get("UserData"), dict) else {}
    return parse_timestamp(user_data.get("LastPlayedDate") or item.get("LastPlayedDate"))


def baseline_build_profile(
    username: str,
    history: list[dict[str, Any]],
    hearts: list[dict[str, Any]],
) -> dict[str, Any]:
    """Build the current production profile from training history and hearts.

    The current default caps playback history at the newest 40 episode plays
    before building the profile; the baseline keeps that behaviour frozen.
    """

    newest_first = _sort_history_newest_first(history)
    limited_history = newest_first[:BASELINE_PROFILE_HISTORY_LIMIT]
    summary = VanguarrService._build_profile_history_context(
        limited_history,
        favorite_items=hearts,
    )
    return VanguarrService._build_profile_payload(username, summary)


def baseline_rank_candidates(
    profile_summary: dict[str, Any],
    candidates: list[dict[str, Any]],
) -> list[tuple[dict[str, Any], float]]:
    ranked = VanguarrService._rank_candidate_pool(
        candidates,
        profile_summary=profile_summary,
    )
    return [
        (
            candidate,
            float(candidate.get("recommendation_features", {}).get("deterministic_score") or 0.0),
        )
        for candidate in ranked
    ]


def _canonical_history_item(item: dict[str, Any]) -> dict[str, Any]:
    updated = dict(item)
    genres = item.get("Genres")
    if isinstance(genres, list):
        updated["Genres"] = canonical_genres(genres)
    return updated


def _canonical_profile_genres(profile: dict[str, Any]) -> dict[str, Any]:
    updated = dict(profile)
    for key in ("top_genres", "primary_genres", "secondary_genres", "recent_genres", "favorite_genres", "adjacent_genres"):
        values = profile.get(key)
        if isinstance(values, list):
            updated[key] = canonical_genres(values)
    ranked = profile.get("ranked_genres")
    if isinstance(ranked, list):
        merged: dict[str, dict[str, Any]] = {}
        for entry in ranked:
            if not isinstance(entry, dict):
                continue
            genre = canonical_genre(entry.get("genre"))
            if not genre:
                continue
            existing = merged.setdefault(
                genre,
                {"genre": genre, "raw_count": 0, "recent_count": 0, "weighted_score": 0.0},
            )
            existing["raw_count"] += max(0, int(entry.get("raw_count") or 0))
            existing["recent_count"] += max(0, int(entry.get("recent_count") or 0))
            existing["weighted_score"] += float(entry.get("weighted_score") or 0.0)
        updated["ranked_genres"] = sorted(
            merged.values(),
            key=lambda item: (-item["weighted_score"], -item["raw_count"], item["genre"].casefold()),
        )
    for key in ("top_titles", "recent_momentum", "repeat_titles", "favorite_titles"):
        entries = profile.get(key)
        if isinstance(entries, list):
            canonical_entries: list[Any] = []
            for entry in entries:
                if isinstance(entry, dict) and isinstance(entry.get("genres"), list):
                    canonical_entry = dict(entry)
                    canonical_entry["genres"] = canonical_genres(entry.get("genres"))
                    canonical_entries.append(canonical_entry)
                else:
                    canonical_entries.append(entry)
            updated[key] = canonical_entries
    feedback = profile.get("explicit_feedback")
    if isinstance(feedback, dict):
        canonical_feedback = dict(feedback)
        for key in ("liked_genres", "disliked_genres"):
            values = feedback.get(key)
            if isinstance(values, list):
                canonical_feedback[key] = canonical_genres(values)
        updated["explicit_feedback"] = canonical_feedback
    return updated


def _canonical_candidate(candidate: dict[str, Any]) -> dict[str, Any]:
    updated = dict(candidate)
    genres = candidate.get("genres")
    if isinstance(genres, list):
        updated["genres"] = canonical_genres(genres)
    return updated


def step1_genre_vocab_build_profile(
    username: str,
    history: list[dict[str, Any]],
    hearts: list[dict[str, Any]],
) -> dict[str, Any]:
    canonical_history = [_canonical_history_item(item) for item in history if isinstance(item, dict)]
    canonical_hearts = [_canonical_history_item(item) for item in hearts if isinstance(item, dict)]
    profile = baseline_build_profile(username, canonical_history, canonical_hearts)
    return _canonical_profile_genres(profile)


def step1_genre_vocab_rank_candidates(
    profile_summary: dict[str, Any],
    candidates: list[dict[str, Any]],
) -> list[tuple[dict[str, Any], float]]:
    canonical_candidates = [_canonical_candidate(candidate) for candidate in candidates]
    return baseline_rank_candidates(profile_summary, canonical_candidates)


def step2_history_decay_build_profile(
    username: str,
    history: list[dict[str, Any]],
    hearts: list[dict[str, Any]],
) -> dict[str, Any]:
    return build_full_history_decayed_profile(username, history, hearts)


def step3_separate_tastes_build_profile(
    username: str,
    history: list[dict[str, Any]],
    hearts: list[dict[str, Any]],
) -> dict[str, Any]:
    return build_separate_tastes_profile(username, history, hearts)


def step4_distinctiveness_build_profile(
    username: str,
    history: list[dict[str, Any]],
    hearts: list[dict[str, Any]],
) -> dict[str, Any]:
    return build_distinctiveness_profile(username, history, hearts)


def _step2_halflife_builder(half_life_days: int):
    def builder(
        username: str,
        history: list[dict[str, Any]],
        hearts: list[dict[str, Any]],
    ) -> dict[str, Any]:
        return build_full_history_decayed_profile(
            username,
            history,
            hearts,
            half_life_days=half_life_days,
        )

    return builder


def _combo_1_2_builder(half_life_days: int):
    def builder(
        username: str,
        history: list[dict[str, Any]],
        hearts: list[dict[str, Any]],
    ) -> dict[str, Any]:
        return build_combo_1_2(username, history, hearts, half_life_days=half_life_days)

    return builder


@dataclass(frozen=True)
class ScoringVariant:
    name: str
    description: str
    build_profile: Callable[[str, list[dict[str, Any]], list[dict[str, Any]]], dict[str, Any]]
    rank_candidates: Callable[
        [dict[str, Any], list[dict[str, Any]]],
        list[tuple[dict[str, Any], float]],
    ]
    rank_with_context: Callable[
        [dict[str, Any], list[dict[str, Any]], dict[str, Any]],
        list[tuple[dict[str, Any], float]],
    ] | None = None


VARIANTS: dict[str, ScoringVariant] = {
    "baseline": ScoringVariant(
        name="baseline",
        description=(
            "Current production scoring: newest 40 episode plays, 12-play recent window, "
            "global genre cap and format_fit."
        ),
        build_profile=baseline_build_profile,
        rank_candidates=baseline_rank_candidates,
    ),
    "step1_genre_vocab": ScoringVariant(
        name="step1_genre_vocab",
        description=(
            "Step 1: one canonical genre vocabulary applied to history, hearts, profile genre fields "
            "and candidate genres, with otherwise baseline scoring."
        ),
        build_profile=step1_genre_vocab_build_profile,
        rank_candidates=step1_genre_vocab_rank_candidates,
    ),
    "step2_history_decay": ScoringVariant(
        name="step2_history_decay",
        description=(
            "Step 2: full playback history per title with an exponential time decay "
            "(90-day half-life), replacing the 40-episode cutoff and 12-play recent window."
        ),
        build_profile=step2_history_decay_build_profile,
        rank_candidates=baseline_rank_candidates,
    ),
    "step3_separate_tastes": ScoringVariant(
        name="step3_separate_tastes",
        description=(
            "Step 3: separate movie and show taste profiles from each side's history, "
            "falling back to the joint profile when a side has fewer than 3 watched titles."
        ),
        build_profile=step3_separate_tastes_build_profile,
        rank_candidates=rank_separate_tastes_candidates,
    ),
    "step4_distinctiveness": ScoringVariant(
        name="step4_distinctiveness",
        description=(
            "Step 4: genre affinity weighted by user genre share against the candidate pool's "
            "genre share, with combination bonuses and no flat cap every candidate reaches."
        ),
        build_profile=step4_distinctiveness_build_profile,
        rank_candidates=rank_distinctiveness_candidates,
    ),
    "step2_halflife_30": ScoringVariant(
        name="step2_halflife_30",
        description="Step 2 with a 30-day history-decay half-life instead of 90 days.",
        build_profile=_step2_halflife_builder(30),
        rank_candidates=baseline_rank_candidates,
    ),
    "step2_halflife_180": ScoringVariant(
        name="step2_halflife_180",
        description="Step 2 with a 180-day history-decay half-life instead of 90 days.",
        build_profile=_step2_halflife_builder(180),
        rank_candidates=baseline_rank_candidates,
    ),
    "combo_1_2": ScoringVariant(
        name="combo_1_2",
        description="Steps 1+2 combined: canonical genre vocabulary on full-history time-decayed profiles and candidates.",
        build_profile=build_combo_1_2,
        rank_candidates=rank_combo_1_2,
    ),
    "combo_1_2_halflife_30": ScoringVariant(
        name="combo_1_2_halflife_30",
        description="Steps 1+2 combined with a 30-day history-decay half-life.",
        build_profile=_combo_1_2_builder(30),
        rank_candidates=rank_combo_1_2,
    ),
    "combo_1_2_halflife_180": ScoringVariant(
        name="combo_1_2_halflife_180",
        description="Steps 1+2 combined with a 180-day history-decay half-life.",
        build_profile=_combo_1_2_builder(180),
        rank_candidates=rank_combo_1_2,
    ),
    "combo_1_3": ScoringVariant(
        name="combo_1_3",
        description="Steps 1+3 combined: canonical genre vocabulary plus separate movie/show taste profiles.",
        build_profile=build_combo_1_3,
        rank_candidates=rank_combo_1_3,
    ),
    "combo_1_2_3": ScoringVariant(
        name="combo_1_2_3",
        description="Steps 1+2+3 combined: canonical genres, full-history time decay, separate movie/show taste profiles.",
        build_profile=build_combo_1_2_3,
        rank_candidates=rank_combo_1_2_3,
    ),
    "v040_part3_candidates": ScoringVariant(
        name="v040_part3_candidates",
        description=(
            "V-040 part 3: candidate sources (franchise/cast/theme neighbours, TMDb recommendation "
            "lists, optional MovieLens similar taste, household, popular, new) with equal-part "
            "z-score ranking and source provenance on every pick."
        ),
        build_profile=baseline_build_profile,
        rank_candidates=rank_part3_candidates,
        rank_with_context=rank_part3_candidate_sources,
    ),
    "v040_part4_ranking": ScoringVariant(
        name="v040_part4_ranking",
        description=(
            "V-040 part 4: source weights fitted per media type on earlier periods and checked "
            "on later ones, shrunk toward equal weights, targeting expected enjoyment (share "
            "watched when available, watched fallback), with explainable score breakdown."
        ),
        build_profile=baseline_build_profile,
        rank_candidates=rank_part4_candidates,
        rank_with_context=rank_part4_candidate_ranking,
    ),
    "v040_movies_part3": ScoringVariant(
        name="v040_movies_part3",
        description=(
            "V-040 first release: part 3 equal-weight candidate sources for movies, today's "
            "baseline scoring for shows, with a 0-1 calibrated movie score for existing thresholds."
        ),
        build_profile=baseline_build_profile,
        rank_candidates=rank_first_release_candidates_default,
        rank_with_context=rank_first_release_candidates,
    ),
}

for _recipe_name in ("RECIPE", "v041_recipe"):
    VARIANTS[_recipe_name] = ScoringVariant(
        name=_recipe_name,
        description=(
            "V-041 RECIPE: equal-weight six-group recipe (content, people, related, household, "
            "crowd, mood) with engagement x decay title weights, movies and shows ranked apart; "
            "delta remaining sources: no MovieLens, no text embeddings."
        ),
        build_profile=baseline_build_profile,
        rank_candidates=rank_recipe_default,
        rank_with_context=score_recipe_for_judge_context,
    )

VARIANTS["v041_recipe_seasonal"] = ScoringVariant(
    name="v041_recipe_seasonal",
    description=(
        "V-041 RECIPE judged with out-of-season damping: Christmas titles (title, collection "
        "or genre says Christmas, or a Christmas keyword backed by the overview) lose the full "
        "score span (48 points, six clipped groups of 4.0) outside 1 November..1 January "
        "server-local of the replay cutoff, unless the person's own history shows a Christmas "
        "title watched out of season; inside the season it equals RECIPE."
    ),
    build_profile=baseline_build_profile,
    rank_candidates=rank_recipe_seasonal_default,
    rank_with_context=score_recipe_for_judge_context_seasonal,
)

for _ablation_source in CANDIDATE_SOURCES:
    _ablation_default, _ablation_context = make_part3_ablation_ranker(_ablation_source)
    _ablation_name = f"v040_ablate_{_ablation_source}"
    VARIANTS[_ablation_name] = ScoringVariant(
        name=_ablation_name,
        description=(
            f"V-040 part 3 ablation: candidate sources with the {_ablation_source} source dropped "
            "and the remaining five sources equally weighted, evaluated movies and shows apart."
        ),
        build_profile=baseline_build_profile,
        rank_candidates=_ablation_default,
        rank_with_context=_ablation_context,
    )


def get_variant(name: str) -> ScoringVariant:
    variant = VARIANTS.get(name)
    if variant is None:
        known = ", ".join(sorted(VARIANTS))
        raise ValueError(f"Unknown scoring variant '{name}'. Known variants: {known}.")
    return variant
