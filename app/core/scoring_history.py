from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
import re
from typing import Any

from app.core.services import VanguarrService


DEFAULT_HALF_LIFE_DAYS = 90
TITLE_WEIGHT_CAP = 2.0


def history_timestamp(value: Any) -> float:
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


def _event_timestamp(item: dict[str, Any]) -> float:
    user_data = item.get("UserData") if isinstance(item.get("UserData"), dict) else {}
    return history_timestamp(user_data.get("LastPlayedDate") or item.get("LastPlayedDate"))


def decay_weight(timestamp: float, newest_timestamp: float, half_life_days: float = DEFAULT_HALF_LIFE_DAYS) -> float:
    if timestamp <= 0 or newest_timestamp <= 0:
        return 0.0
    half_life = max(1.0, float(half_life_days))
    age_days = max(0.0, (newest_timestamp - timestamp) / 86400.0)
    return 0.5 ** (age_days / half_life)


def build_full_history_decayed_profile(
    username: str,
    history: list[dict[str, Any]],
    hearts: list[dict[str, Any]],
    *,
    half_life_days: int = DEFAULT_HALF_LIFE_DAYS,
) -> dict[str, Any]:
    """Build a profile from every play, weighted by an exponential time decay.

    There is no episode cutoff and no 12-play recent window: every play contributes
    0.5 ** (age_days / half_life_days) relative to the newest play in the input, with
    a per-title weight cap so a binge cannot dominate the taste model.
    """

    newest = max((_event_timestamp(item) for item in history if isinstance(item, dict)), default=0.0)
    grouped: dict[tuple[str, str], dict[str, Any]] = {}
    recent_genre_weights: Counter[str] = Counter()
    genre_counts: Counter[str] = Counter()
    genre_title_counts: Counter[str] = Counter()
    genre_pairs: Counter[tuple[str, str]] = Counter()
    media_type_counts: Counter[str] = Counter()
    release_years: list[int] = []

    for item in history:
        if not isinstance(item, dict):
            continue
        media_type = VanguarrService._map_history_media_type(item.get("Type")) or "other"
        if media_type not in {"movie", "tv"}:
            continue
        title = VanguarrService._seed_title(item, media_type).strip()
        if not title:
            continue
        key = (title.casefold(), media_type)
        timestamp = _event_timestamp(item)
        weight = decay_weight(timestamp, newest, half_life_days)
        entry = grouped.setdefault(
            key,
            {
                "title": title,
                "media_type": media_type,
                "play_count": 0,
                "genres": [],
                "community_rating": item.get("CommunityRating"),
                "last_played": None,
                "release_year": None,
                "_last_timestamp": 0.0,
                "_decay_weight": 0.0,
                "_recent_decay": 0.0,
            },
        )
        entry["play_count"] += 1
        entry["_decay_weight"] += weight
        if timestamp >= float(entry["_last_timestamp"] or 0.0):
            entry["_last_timestamp"] = timestamp
            entry["last_played"] = (
                (item.get("UserData") or {}).get("LastPlayedDate")
                if isinstance(item.get("UserData"), dict)
                else item.get("LastPlayedDate")
            )
        if entry.get("community_rating") is None and item.get("CommunityRating") is not None:
            entry["community_rating"] = item.get("CommunityRating")
        if entry.get("release_year") is None:
            entry["release_year"] = VanguarrService._extract_history_release_year(item)
        entry["genres"] = VanguarrService._merge_unique_strings(
            entry["genres"],
            VanguarrService._normalize_genres(item.get("Genres", []), limit=6),
        )
        if timestamp > 0 and newest - timestamp <= max(1.0, float(half_life_days)) * 86400.0:
            entry["_recent_decay"] += weight

    for entry in grouped.values():
        media_type_counts[str(entry["media_type"])] += 1
        weight = min(TITLE_WEIGHT_CAP, float(entry["_decay_weight"] or 0.0))
        entry_weight = weight if weight > 0 else 0.1
        genres = VanguarrService._normalize_genres(entry.get("genres", []), limit=6)
        entry["genres"] = genres
        for genre in genres:
            genre_counts[genre] += entry_weight
            genre_title_counts[genre] += 1
        for source_genre in genres:
            for target_genre in genres:
                if source_genre != target_genre:
                    genre_pairs[(source_genre, target_genre)] += entry_weight
        recent_weight = min(TITLE_WEIGHT_CAP, float(entry["_recent_decay"] or 0.0))
        for genre in genres:
            if recent_weight > 0:
                recent_genre_weights[genre] += recent_weight
        release_year = VanguarrService._coerce_int(entry.get("release_year"))
        if release_year is not None:
            release_years.append(release_year)

    ranked_genres = VanguarrService._rank_genres(genre_counts, Counter(), recent_weight_percent=0)
    primary_genres = [genre for genre, _score in ranked_genres[:4]]
    secondary_genres = [genre for genre, _score in ranked_genres[4:8]]
    recent_genres = [genre for genre, _count in recent_genre_weights.most_common(4)]

    ranked_entries = sorted(
        grouped.values(),
        key=lambda entry: (
            -float(entry.get("_decay_weight") or 0.0),
            -int(entry.get("play_count") or 0),
            -float(entry.get("_last_timestamp") or 0.0),
            str(entry.get("title") or "").casefold(),
        ),
    )
    cleaned_entries = []
    for entry in ranked_entries:
        cleaned = dict(entry)
        cleaned["genres"] = VanguarrService._normalize_genres(cleaned.get("genres", []), limit=5)
        for internal in ("_last_timestamp", "_decay_weight", "_recent_decay"):
            cleaned.pop(internal, None)
        cleaned_entries.append(cleaned)

    recent_entries = sorted(
        cleaned_entries,
        key=lambda entry: (
            -float(grouped[(str(entry["title"]).casefold(), str(entry["media_type"]))]["_last_timestamp"] or 0.0),
            str(entry.get("title") or "").casefold(),
        ),
    )[:5]

    favorite_grouped: dict[tuple[str, str], dict[str, Any]] = {}
    favorite_genre_counts: Counter[str] = Counter()
    for item in hearts:
        if not isinstance(item, dict):
            continue
        media_type = VanguarrService._map_history_media_type(item.get("Type"))
        if media_type not in {"movie", "tv"}:
            continue
        title = VanguarrService._seed_title(item, media_type).strip()
        if not title:
            continue
        key = (title.casefold(), media_type)
        genres = VanguarrService._normalize_genres(item.get("Genres", []), limit=6)
        entry = favorite_grouped.setdefault(
            key,
            {
                "title": title,
                "media_type": media_type,
                "play_count": 0,
                "genres": [],
                "community_rating": item.get("CommunityRating"),
                "last_played": None,
            },
        )
        entry["genres"] = VanguarrService._merge_unique_strings(entry["genres"], genres)
        if entry.get("community_rating") is None and item.get("CommunityRating") is not None:
            entry["community_rating"] = item.get("CommunityRating")
        for genre in genres:
            favorite_genre_counts[genre] += 1

    favorite_entries = list(favorite_grouped.values())
    favorite_entries.sort(key=lambda entry: str(entry.get("title") or "").casefold())
    for entry in favorite_entries:
        entry["genres"] = VanguarrService._normalize_genres(entry.get("genres", []), limit=5)

    top_titles = cleaned_entries[:8]
    recent_momentum = recent_entries
    repeat_titles = [entry for entry in cleaned_entries if int(entry.get("play_count") or 0) > 1][:5]
    ranked_genre_details = [
        {
            "genre": genre,
            "raw_count": int(genre_title_counts.get(genre, 0)),
            "recent_count": int(recent_genre_weights.get(genre, 0)),
            "weighted_score": round(score, 3),
        }
        for genre, score in ranked_genres[:8]
    ]
    total_genre_weight = sum(float(count) for count in genre_counts.values())
    focus_share = 0.0
    if total_genre_weight and primary_genres:
        focus_share = sum(float(genre_counts.get(genre, 0)) for genre in primary_genres[:3]) / total_genre_weight

    summary = {
        "history_count": len([item for item in history if isinstance(item, dict)]),
        "unique_titles": len(grouped),
        "top_titles": top_titles,
        "top_genres": [genre for genre, _count in genre_counts.most_common(8)],
        "ranked_genres": ranked_genre_details,
        "primary_genres": primary_genres,
        "secondary_genres": secondary_genres,
        "recent_genres": recent_genres,
        "recent_momentum": recent_momentum,
        "repeat_titles": repeat_titles,
        "favorite_titles": favorite_entries[:6],
        "favorite_genres": [genre for genre, _count in favorite_genre_counts.most_common(6)],
        "favorite_signal_count": len(favorite_grouped),
        "format_preference": VanguarrService._determine_format_preference(media_type_counts),
        "release_year_preference": VanguarrService._build_release_year_preference(release_years),
        "average_top_rating": VanguarrService._average_rating(top_titles),
        "genre_focus_share": round(focus_share, 3),
        "recent_signal_weight_percent": 0,
        "discovery_lanes": VanguarrService._build_discovery_lanes(
            primary_genres=primary_genres,
            secondary_genres=secondary_genres,
            recent_genres=recent_genres,
            genre_pairs=genre_pairs,
        ),
    }
    return VanguarrService._build_profile_payload(username, summary)
