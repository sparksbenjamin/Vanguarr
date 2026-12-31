"""Parental limits for limited Jellyfin accounts (V-041 blocker 5).

Rules
-----
* Each account's limit comes from its Jellyfin user policy: ``MaxParentalRating`` (an age
  score), ``MaxParentalSubRating`` (a content sub score) and ``BlockUnratedItems`` (item types
  whose unrated items the account refuses). Nothing is hard-coded per household.
* A title's rating comes from the library item's ``OfficialRating`` first, else from the TMDb
  certification stored with the title's facts (``US`` first, then the server's country taken
  from Jellyfin's ``UICulture`` region, e.g. ``en-US`` -> ``US``).
* Ratings map to ages through one documented table (``RATING_AGE_TABLE``, Jellyfin's own US
  age numbers: G 0, PG 10, PG-13 13, R 17, NC-17 18, TV-Y 0, TV-Y7 7, TV-G 0, TV-PG 10,
  TV-14 14, TV-MA 18, plus common foreign systems). Strings such as ``NR``, ``Not Rated``,
  ``Unrated`` or an empty rating have no score and are "no usable rating".
* Comparison mirrors Jellyfin's ``BuildMaxParentalRatingFilter``: an item is within the limit
  when ``score < max`` or (``score == max`` and its sub score, 0 when unknown, is within the
  limit's sub score). Unlike Jellyfin - which shows unrated items unless ``BlockUnratedItems``
  says otherwise - Vanguarr fails closed: for an account WITH a limit a title with no usable
  rating from either source is never suggested.
* Unlimited accounts (no score limit and no Movie/Series unrated block) are unaffected.
* An unreadable policy fails closed: the account is treated as limited with nothing allowed.
* A limit that carries only a sub score (no main score) cannot be compared and also fails
  closed. A limit that only blocks unrated Movie/Series still lets rated titles through.
"""

from __future__ import annotations

import json
import logging
from typing import Any, Iterable

from sqlalchemy import select

from app.core.v041_contract import v041_normalize_media_type, v041_title_key

logger = logging.getLogger("vanguarr")

# Unrated item types (Jellyfin UnratedItem enum, lower-cased) that matter for suggestions.
RELEVANT_UNRATED_TYPES = frozenset({"movie", "series"})

# One documented rating-to-age table. Ages are the plain numbers Jellyfin compares
# (its US table: G 0, TV-Y7 7, PG 10, PG-13 13, TV-14 14, R 17, NC-17/TV-MA 18). Foreign
# systems use their own age labels; bare-number labels are ages directly. Unrated markers
# (NR, Not Rated, Unrated, N/A, Unknown, empty) are deliberately absent: no score.
RATING_AGE_TABLE: dict[str, int] = {
    # US movie (MPA) and TV (TV Parental Guidelines)
    "APPROVED": 0,
    "G": 0,
    "PG": 10,
    "PG-13": 13,
    "R": 17,
    "NC-17": 18,
    "X": 18,
    "TV-Y": 0,
    "TV-Y7": 7,
    "TV-Y7-FV": 7,
    "TV-G": 0,
    "TV-PG": 10,
    "TV-14": 14,
    "TV-MA": 18,
    # GB
    "U": 0,
    "12": 12,
    "12A": 12,
    "15": 15,
    "18": 18,
    "R18": 18,
    # Germany (FSK)
    "FSK 0": 0,
    "FSK 6": 6,
    "FSK 12": 12,
    "FSK 16": 16,
    "FSK 18": 18,
    # France
    "TP": 0,
    "TOUS PUBLICS": 0,
    "TOUS PUBLIC": 0,
    "-10": 10,
    "-12": 12,
    "-16": 16,
    "-18": 18,
    # Australia
    "M": 15,
    "MA15+": 15,
    "R18+": 18,
    "X18+": 18,
    # Canada
    "E": 0,
    "C": 0,
    "C8": 8,
    "14A": 14,
    "18A": 18,
    "A": 18,
    # Japan
    "PG12": 12,
    "R15+": 15,
    # Italy / Spain / Netherlands / Sweden / Brazil / Korea
    "T": 0,
    "VM14": 14,
    "VM18": 18,
    "APTA": 0,
    "AL": 0,
    "BTL": 0,
    "L": 0,
    "6": 6,
    "7": 7,
    "9": 9,
    "10": 10,
    "11": 11,
    "14": 14,
    "16": 16,
    "19": 18,
    "18+": 18,
    "16+": 16,
    "12+": 12,
}


def _normalize_rating_label(value: Any) -> str:
    return " ".join(str(value or "").strip().upper().split())


def rating_age_score(value: Any) -> int | None:
    """Age score for one rating string, or None when it is not a usable rating."""
    label = _normalize_rating_label(value)
    if not label:
        return None
    return RATING_AGE_TABLE.get(label)


def _coerce_optional_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return int(value)
    text = str(value or "").strip()
    if not text:
        return None
    try:
        return int(float(text))
    except ValueError:
        return None


def parse_policy(policy: Any) -> dict[str, Any]:
    """Normalize a Jellyfin user policy dict into a limit record."""
    if not isinstance(policy, dict):
        return {
            "readable": False,
            "limited": True,
            "allow_nothing": True,
            "max_score": None,
            "max_sub_score": None,
            "block_unrated": (),
        }
    max_score = _coerce_optional_int(policy.get("MaxParentalRating"))
    max_sub = _coerce_optional_int(policy.get("MaxParentalSubRating"))
    raw_block = policy.get("BlockUnratedItems")
    block_unrated: tuple[str, ...] = ()
    if isinstance(raw_block, (list, tuple, set)):
        block_unrated = tuple(
            sorted({str(value).strip().casefold() for value in raw_block if str(value or "").strip()})
        )
    blocks_relevant = bool(set(block_unrated) & RELEVANT_UNRATED_TYPES)
    limited = max_score is not None or max_sub is not None or blocks_relevant
    # A sub score with no main score cannot be compared against an item's age.
    allow_nothing = limited and max_score is None and max_sub is not None
    return {
        "readable": True,
        "limited": limited,
        "allow_nothing": allow_nothing,
        "max_score": max_score,
        "max_sub_score": max_sub,
        "block_unrated": block_unrated,
    }


def rating_score_allowed(limit: dict[str, Any], score: int | None) -> bool:
    """Whether an item whose rating maps to ``score`` is allowed under this limit."""
    if not limit.get("readable", False):
        return False
    if not limit.get("limited", False):
        return True
    if limit.get("allow_nothing"):
        return False
    if score is None:
        # Fail closed: a title without a usable rating is never shown to a limited account.
        return False
    max_score = limit.get("max_score")
    if max_score is None:
        # Limit is only "block unrated": rated titles pass, unrated ones were caught above.
        return True
    if score < max_score:
        return True
    # Jellyfin compares the sub score only at the boundary; unknown sub score counts as 0.
    return score == max_score and 0 <= int(limit.get("max_sub_score") or 0)


def _certifications_map(certifications: Any) -> dict[str, str]:
    if not isinstance(certifications, dict):
        return {}
    cleaned: dict[str, str] = {}
    for country, rating in certifications.items():
        code = str(country or "").strip().upper()
        text = str(rating or "").strip()
        if code and text:
            cleaned[code] = text
    return cleaned


def title_rating_score(
    official_rating: Any,
    certifications: Any,
    server_country: str = "",
) -> int | None:
    """Age score for one title: library OfficialRating, else TMDb cert (US then server country)."""
    candidates: list[Any] = [official_rating]
    certs = _certifications_map(certifications)
    countries: list[str] = ["US"]
    country = str(server_country or "").strip().upper()
    if country and country != "US":
        countries.append(country)
    for code in countries:
        candidates.append(certs.get(code))
    for value in candidates:
        score = rating_age_score(value)
        if score is not None:
            return score
    return None


def library_title_rating_index(service: Any, server_country: str = "") -> dict[str, int | None]:
    """title_key -> age score (or None) from library OfficialRating and stored facts certs."""
    from app.core.library_facts import collect_library_titles
    from app.core.models import LibraryFact

    with service.session_scope() as session:
        titles = collect_library_titles(session)
        facts: dict[str, dict[str, Any]] = {}
        for row in session.scalars(select(LibraryFact).where(LibraryFact.status == "ok")):
            try:
                payload = json.loads(row.facts_json or "{}")
            except (TypeError, ValueError):
                continue
            if isinstance(payload, dict):
                facts[str(row.title_key)] = payload
    index: dict[str, int | None] = {}
    for entry in titles:
        fact = facts.get(entry["title_key"]) or {}
        index[entry["title_key"]] = title_rating_score(
            entry.get("official_rating"),
            fact.get("certifications"),
            server_country,
        )
    return index


def filter_allowed_keys(
    keys: Iterable[str],
    limit: dict[str, Any],
    rating_index: dict[str, int | None],
) -> list[str]:
    """Drop allowed title keys a limited account may not see."""
    kept: list[str] = []
    for key in keys:
        if rating_score_allowed(limit, rating_index.get(str(key))):
            kept.append(str(key))
    return sorted(kept)


async def server_country_code(reader: Any) -> str:
    """Server country from Jellyfin's UICulture region, or '' when unreadable."""
    getter = getattr(reader, "get_server_country_code", None)
    if not callable(getter):
        return ""
    try:
        return str(await getter() or "").strip().upper()
    except Exception:  # noqa: BLE001 - country is a preference, US stays first regardless
        logger.info("Could not read the server country from Jellyfin; using US certifications only.")
        return ""


async def resolve_user_limit(reader: Any, user: dict[str, Any]) -> dict[str, Any] | None:
    """Read one account's limit from its Jellyfin user policy; None when unreadable."""
    policy = user.get("Policy") if isinstance(user, dict) else None
    if isinstance(policy, dict):
        return parse_policy(policy)
    getter = getattr(reader, "get_user_policy", None)
    user_id = str(user.get("Id") or "").strip() if isinstance(user, dict) else ""
    if callable(getter) and user_id:
        try:
            fetched = await getter(user_id)
        except Exception:  # noqa: BLE001 - unreadable policy fails closed
            return None
        if isinstance(fetched, dict):
            return parse_policy(fetched)
    return None


async def filter_legacy_candidates(
    service: Any,
    user: dict[str, Any],
    candidates: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], int]:
    """Filter today's candidate shortlist for one account's parental limit.

    Returns (kept_candidates, blocked_count). Unreadable policies and unrated titles on
    limited accounts are blocked (fail closed); unlimited accounts are untouched.
    """
    if not candidates:
        return list(candidates), 0
    reader = getattr(service, "media_server", None)
    limit = await resolve_user_limit(reader, user)
    if limit is None:
        logger.warning(
            "Parental policy for %s could not be read; withholding suggestions (fail closed).",
            str(user.get("Name") or "unknown"),
        )
        return [], len(candidates)
    if not limit["limited"]:
        return list(candidates), 0
    country = await server_country_code(reader)
    index = library_title_rating_index(service, country)
    tmdb_id_of = getattr(service, "_candidate_tmdb_id", None)
    kept: list[dict[str, Any]] = []
    blocked = 0
    for candidate in candidates:
        if not isinstance(candidate, dict):
            blocked += 1
            continue
        media_type = v041_normalize_media_type(candidate.get("media_type")) or "movie"
        title = str(candidate.get("title") or "").strip()
        tmdb_id: int | None = None
        if callable(tmdb_id_of):
            try:
                tmdb_id = tmdb_id_of(candidate)
            except Exception:  # noqa: BLE001 - an unreadable id simply means no library match
                tmdb_id = None
        if tmdb_id is None:
            raw_tmdb = candidate.get("tmdb_id")
            if isinstance(raw_tmdb, (int, float)) and int(raw_tmdb) > 0:
                tmdb_id = int(raw_tmdb)
        title_key = v041_title_key(media_type, tmdb_id, title)
        if rating_score_allowed(limit, index.get(title_key)):
            kept.append(candidate)
        else:
            blocked += 1
    return kept, blocked


__all__ = [
    "RATING_AGE_TABLE",
    "filter_allowed_keys",
    "filter_legacy_candidates",
    "library_title_rating_index",
    "parse_policy",
    "rating_age_score",
    "rating_score_allowed",
    "resolve_user_limit",
    "server_country_code",
    "title_rating_score",
]
