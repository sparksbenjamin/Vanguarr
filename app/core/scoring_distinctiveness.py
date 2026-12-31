from __future__ import annotations

from typing import Any

from app.core.services import VanguarrService


GENRE_AFFINITY_WEIGHT = 0.38
USER_SHARES_KEY = "_genre_user_shares"
MIN_LIBRARY_SHARE = 0.02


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
        ordered[:40],
        favorite_items=hearts,
    )
    return VanguarrService._build_profile_payload(username, summary)


def _user_genre_shares(profile: dict[str, Any]) -> dict[str, float]:
    shares: dict[str, float] = {}
    ranked = profile.get("ranked_genres")
    if isinstance(ranked, list):
        weights: dict[str, float] = {}
        for entry in ranked:
            if not isinstance(entry, dict):
                continue
            genre = str(entry.get("genre") or "").strip().casefold()
            if not genre:
                continue
            weights[genre] = weights.get(genre, 0.0) + max(0.0, float(entry.get("weighted_score") or 0.0))
        total = sum(weights.values())
        if total > 0:
            shares = {genre: weight / total for genre, weight in weights.items()}
    if not shares:
        top_genres = profile.get("top_genres")
        if isinstance(top_genres, list):
            genres = [str(genre).strip().casefold() for genre in top_genres if str(genre).strip()]
            if genres:
                share = 1.0 / len(genres)
                shares = {genre: share for genre in genres}
    return shares


def build_distinctiveness_profile(
    username: str,
    history: list[dict[str, Any]],
    hearts: list[dict[str, Any]],
) -> dict[str, Any]:
    profile = _baseline_build_profile(username, history, hearts)
    enriched = dict(profile)
    enriched[USER_SHARES_KEY] = _user_genre_shares(profile)
    return enriched


def _library_genre_shares(candidates: list[dict[str, Any]]) -> dict[str, float]:
    counts: dict[str, int] = {}
    total = max(1, len(candidates))
    for candidate in candidates:
        genres = candidate.get("genres")
        if not isinstance(genres, list):
            continue
        seen: set[str] = set()
        for genre in genres:
            key = str(genre or "").strip().casefold()
            if not key or key in seen:
                continue
            seen.add(key)
            counts[key] = counts.get(key, 0) + 1
    return {genre: count / total for genre, count in counts.items()}


def _smooth_lift(lift: float) -> float:
    if lift <= 0:
        return 0.0
    return lift / (1.0 + lift)


def distinctiveness_component(
    candidate_genres: list[Any],
    user_shares: dict[str, float],
    library_shares: dict[str, float],
) -> float:
    """Return a smooth 0..<0.38 genre component based on rarity and combinations."""

    matches: list[tuple[str, float, float]] = []
    seen: set[str] = set()
    for raw in candidate_genres or []:
        genre = str(raw or "").strip().casefold()
        if not genre or genre in seen:
            continue
        seen.add(genre)
        share = float(user_shares.get(genre, 0.0))
        if share <= 0:
            continue
        library_share = max(float(library_shares.get(genre, 0.0)), MIN_LIBRARY_SHARE)
        lift_factor = _smooth_lift(share / library_share)
        matches.append((genre, share, lift_factor))

    if not matches:
        return 0.0

    single = sum(share * lift_factor for _genre, share, lift_factor in matches)
    pair_bonus = 0.0
    for index, (_genre_a, share_a, lift_a) in enumerate(matches):
        for _genre_b, share_b, lift_b in matches[index + 1 :]:
            pair_bonus += share_a * share_b * lift_a * lift_b
    raw = single + pair_bonus
    distinctiveness = raw / (1.0 + raw)
    return round(GENRE_AFFINITY_WEIGHT * distinctiveness, 6)


def rank_distinctiveness_candidates(
    profile_summary: dict[str, Any],
    candidates: list[dict[str, Any]],
) -> list[tuple[dict[str, Any], float]]:
    user_shares_raw = profile_summary.get(USER_SHARES_KEY)
    user_shares = (
        {str(key).casefold(): float(value) for key, value in user_shares_raw.items()}
        if isinstance(user_shares_raw, dict)
        else _user_genre_shares(profile_summary)
    )
    library_shares = _library_genre_shares(candidates)
    ranked = VanguarrService._rank_candidate_pool(candidates, profile_summary=profile_summary)
    scored: list[tuple[dict[str, Any], float]] = []
    for candidate in ranked:
        features = candidate.setdefault("recommendation_features", {})
        breakdown = features.get("score_breakdown")
        if not isinstance(breakdown, dict):
            breakdown = {}
            features["score_breakdown"] = breakdown
        genres = candidate.get("genres") if isinstance(candidate.get("genres"), list) else []
        replacement = distinctiveness_component(genres, user_shares, library_shares)
        old_value = float(breakdown.get("genre_affinity", 0.0) or 0.0)
        breakdown["genre_affinity"] = replacement
        deterministic = round(
            max(0.0, min(1.0, float(features.get("deterministic_score") or 0.0) - old_value + replacement)),
            3,
        )
        features["deterministic_score"] = deterministic
        scored.append((candidate, deterministic))
    return scored
