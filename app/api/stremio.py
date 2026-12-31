"""Stremio addon helpers that publish Vanguarr picks as Gelato-ready catalogs.

Gelato imports Stremio catalogs from AIOStreams and turns them into Jellyfin
libraries backed by on-demand streams. Vanguarr publishes one catalog pair
(movie + series) per profile plus a household blend so watch-history driven
picks can be streamed without a Seerr request.

This module holds pure building blocks only: catalog ids, manifest assembly and
the Stremio meta mapping. Persistence lives in ``VanguarrService``.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from datetime import date
from typing import Any

ADDON_ID = "org.vanguarr.stremio"
ADDON_NAME = "Vanguarr"
ADDON_DESCRIPTION = (
    "Watch-history driven movie and series picks from Vanguarr. "
    "Use with AIOStreams so Gelato can import the catalogs."
)

HOUSEHOLD_SLUG = "all"
HOUSEHOLD_NAME = "Suggested"

MEDIA_TYPE_TO_STREMIO_TYPE: dict[str, str] = {"movie": "movie", "tv": "series"}
STREMIO_TYPE_TO_MEDIA_TYPE: dict[str, str] = {
    stremio_type: media_type for media_type, stremio_type in MEDIA_TYPE_TO_STREMIO_TYPE.items()
}
STREMIO_TYPES: tuple[str, ...] = ("movie", "series")

_POSTER_BASE_URL = "https://image.tmdb.org/t/p/w500"
_METAHUB_POSTER_TEMPLATE = "https://images.metahub.space/poster/medium/{imdb_id}/img"
_IMDB_PATTERN = re.compile(r"^tt\d+$")
_SLUG_PATTERN = re.compile(r"[^a-z0-9]+")


def normalize_imdb_id(value: Any) -> str | None:
    """Return a validated IMDb id (``tt…``) or ``None``."""
    cleaned = str(value or "").strip()
    if not cleaned:
        return None
    if cleaned.lower().startswith("imdb:"):
        cleaned = cleaned.split(":", 1)[1].strip()
    if not _IMDB_PATTERN.match(cleaned):
        return None
    return cleaned


def profile_slug(username: str) -> str:
    """Return the URL-safe slug used inside a profile's catalog ids."""
    slug = _SLUG_PATTERN.sub("-", str(username or "").strip().lower()).strip("-")
    return slug or "profile"


def catalog_id_for(slug: str, stremio_type: str) -> str:
    """Return the Stremio catalog id for a profile slug and Stremio type."""
    suffix = "movies" if stremio_type == "movie" else "shows"
    return f"vanguarr-{slug}-{suffix}"


def catalog_display_name(username: str | None, stremio_type: str) -> str:
    """Return the human-readable shelf name a Stremio client (and Gelato) shows."""
    kind = "Movies" if stremio_type == "movie" else "Shows"
    if username is None:
        return f"Vanguarr: {HOUSEHOLD_NAME} {kind}"
    return f"Vanguarr: {username} {kind}"


def build_catalog_definitions(
    usernames: Sequence[str],
    *,
    include_household: bool = True,
) -> list[dict[str, Any]]:
    """Build the catalog list for the addon manifest.

    Each profile gets a movie catalog and a series catalog. The optional
    household blend (``username=None``) aggregates every profile. The household
    slug is reserved so a profile that slugifies to ``all`` is suffixed.
    """
    definitions: list[dict[str, Any]] = []
    seen_slugs: set[str] = set()

    for raw_username in usernames:
        username = str(raw_username or "").strip()
        if not username:
            continue
        slug = profile_slug(username)
        if slug == HOUSEHOLD_SLUG:
            slug = f"{slug}-profile"
        if slug in seen_slugs:
            continue
        seen_slugs.add(slug)
        for stremio_type in STREMIO_TYPES:
            definitions.append(
                {
                    "type": stremio_type,
                    "id": catalog_id_for(slug, stremio_type),
                    "name": catalog_display_name(username, stremio_type),
                    "username": username,
                    "slug": slug,
                }
            )

    if include_household:
        for stremio_type in STREMIO_TYPES:
            definitions.append(
                {
                    "type": stremio_type,
                    "id": catalog_id_for(HOUSEHOLD_SLUG, stremio_type),
                    "name": catalog_display_name(None, stremio_type),
                    "username": None,
                    "slug": HOUSEHOLD_SLUG,
                }
            )

    return definitions


def build_manifest(
    *,
    version: str,
    catalog_definitions: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """Return the Stremio addon manifest for the given catalog definitions."""
    return {
        "id": ADDON_ID,
        "version": str(version),
        "name": ADDON_NAME,
        "description": ADDON_DESCRIPTION,
        "resources": ["catalog"],
        "types": list(STREMIO_TYPES),
        "catalogs": [
            {
                "type": str(entry["type"]),
                "id": str(entry["id"]),
                "name": str(entry["name"]),
                "extra": [{"name": "skip", "isRequired": False}],
            }
            for entry in catalog_definitions
        ],
        "behaviorHints": {"configurable": False},
    }


def is_future_release(release_date: Any, *, today: date | None = None) -> bool:
    """Return True when a TMDb-style release date is in the future.

    Accepts ``YYYY-MM-DD`` and ``YYYY`` values. A bare year is only treated as
    future when it is beyond the current year, because the day is unknown.
    """
    raw = str(release_date or "").strip()
    if not raw:
        return False
    reference = today or date.today()
    match = re.match(r"^(\d{4})(?:-(\d{2})(?:-(\d{2}))?)?", raw)
    if not match:
        return False
    year = int(match.group(1))
    month = int(match.group(2)) if match.group(2) else None
    day = int(match.group(3)) if match.group(3) else None
    if month is None or day is None:
        return year > reference.year
    try:
        parsed = date(year, month, day)
    except ValueError:
        return year > reference.year
    return parsed > reference


def poster_url_for(poster_path: Any, imdb_id: str) -> str:
    """Return a poster URL, preferring the TMDb CDN and falling back to MetaHub."""
    path = str(poster_path or "").strip()
    if path.startswith("/"):
        return f"{_POSTER_BASE_URL}{path}"
    if path.startswith("http://") or path.startswith("https://"):
        return path
    return _METAHUB_POSTER_TEMPLATE.format(imdb_id=imdb_id)


def meta_from_item(item: Mapping[str, Any]) -> dict[str, Any] | None:
    """Convert a stored catalog item into a Stremio catalog meta.

    Returns ``None`` when the item cannot be represented (missing IMDb id,
    unsupported type or missing title) so callers can filter with ``is not None``.
    """
    imdb_id = normalize_imdb_id(item.get("imdb_id"))
    stremio_type = str(item.get("stremio_type") or "").strip().lower()
    title = str(item.get("title") or "").strip()
    if imdb_id is None or stremio_type not in STREMIO_TYPES or not title:
        return None

    meta: dict[str, Any] = {
        "id": imdb_id,
        "type": stremio_type,
        "name": title,
        "poster": str(item.get("poster_url") or "").strip() or poster_url_for("", imdb_id),
        "posterShape": "poster",
    }

    overview = str(item.get("overview") or "").strip()
    if overview:
        meta["description"] = overview

    year = item.get("year")
    if year not in (None, ""):
        meta["releaseInfo"] = str(year)

    genres = item.get("genres")
    if isinstance(genres, str):
        genre_list = [genre.strip() for genre in genres.split(",") if genre.strip()]
    elif isinstance(genres, Iterable):
        genre_list = [str(genre).strip() for genre in genres if str(genre).strip()]
    else:
        genre_list = []
    if genre_list:
        meta["genres"] = genre_list[:6]

    return meta


def build_catalog_payload(items: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """Return a Stremio catalog response (``{"metas": [...]}``) for stored items."""
    metas = [meta for meta in (meta_from_item(item) for item in items) if meta is not None]
    return {"metas": metas}
