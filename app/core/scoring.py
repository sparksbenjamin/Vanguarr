from __future__ import annotations

import os
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable

# Keep the offline judge from triggering LiteLLM's model-cost fetch on import.
os.environ.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")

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


@dataclass(frozen=True)
class ScoringVariant:
    name: str
    description: str
    build_profile: Callable[[str, list[dict[str, Any]], list[dict[str, Any]]], dict[str, Any]]
    rank_candidates: Callable[
        [dict[str, Any], list[dict[str, Any]]],
        list[tuple[dict[str, Any], float]],
    ]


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
}


def get_variant(name: str) -> ScoringVariant:
    variant = VARIANTS.get(name)
    if variant is None:
        known = ", ".join(sorted(VARIANTS))
        raise ValueError(f"Unknown scoring variant '{name}'. Known variants: {known}.")
    return variant
