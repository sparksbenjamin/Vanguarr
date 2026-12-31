from __future__ import annotations

from collections.abc import Iterable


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
