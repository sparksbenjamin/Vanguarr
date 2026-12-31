from __future__ import annotations

from collections.abc import Iterable
from typing import Any


# One genre vocabulary for Jellyfin genres, TMDb genres and profile genre fields.
# Keys are lower-case aliases; values are the canonical display names.
GENRE_ALIASES: dict[str, str] = {
    "science fiction": "Science Fiction",
    "sci-fi": "Science Fiction",
    "sci fi": "Science Fiction",
    "scifi": "Science Fiction",
    "sci-fi & fantasy": "Science Fiction",
    "sci-fi and fantasy": "Science Fiction",
    "science-fiction": "Science Fiction",
    "fantasy": "Fantasy",
    "reality": "Reality",
    "reality-tv": "Reality",
    "reality tv": "Reality",
    "action": "Action",
    "action & adventure": "Action",
    "action and adventure": "Action",
    "adventure": "Adventure",
    "kids": "Family",
    "family": "Family",
    "kids & family": "Family",
    "kids and family": "Family",
    "war & politics": "War & Politics",
    "war and politics": "War & Politics",
    "war": "War & Politics",
    "politics": "War & Politics",
    "tv movie": "TV Movie",
    "tv-movie": "TV Movie",
    "film-noir": "Film Noir",
    "film noir": "Film Noir",
    "game show": "Game Show",
    "game-show": "Game Show",
    "talk show": "Talk Show",
    "talk-show": "Talk Show",
    "soap": "Soap",
    "soap opera": "Soap",
    "mini-series": "Miniseries",
    "miniseries": "Miniseries",
    "sport": "Sports",
    "sports": "Sports",
    "music": "Music",
    "musical": "Music",
    "documentary": "Documentary",
    "drama": "Drama",
    "comedy": "Comedy",
    "crime": "Crime",
    "thriller": "Thriller",
    "mystery": "Mystery",
    "horror": "Horror",
    "animation": "Animation",
    "anime": "Anime",
    "history": "History",
    "western": "Western",
    "romance": "Romance",
    "romantic": "Romance",
    "news": "News",
    "short": "Short",
    "shorts": "Short",
}


def canonical_genre(raw_value: object) -> str:
    text = str(raw_value or "").strip()
    if not text:
        return ""
    mapped = GENRE_ALIASES.get(text.casefold())
    if mapped:
        return mapped
    collapsed = " ".join(text.split())
    return GENRE_ALIASES.get(collapsed.casefold(), collapsed)


def canonical_genres(values: Iterable[object], *, limit: int | None = None) -> list[str]:
    normalized: list[str] = []
    seen: set[str] = set()
    for raw_value in values or []:
        genre = canonical_genre(raw_value)
        if not genre:
            continue
        key = genre.casefold()
        if key in seen:
            continue
        normalized.append(genre)
        seen.add(key)
        if limit is not None and len(normalized) >= limit:
            break
    return normalized


def canonicalize_history_item(item: dict[str, Any]) -> dict[str, Any]:
    updated = dict(item)
    genres = item.get("Genres")
    if isinstance(genres, list):
        updated["Genres"] = canonical_genres(genres)
    return updated


def canonicalize_profile_genres(profile: dict[str, Any]) -> dict[str, Any]:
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


def canonicalize_candidate(candidate: dict[str, Any]) -> dict[str, Any]:
    updated = dict(candidate)
    genres = candidate.get("genres")
    if isinstance(genres, list):
        updated["genres"] = canonical_genres(genres)
    return updated
