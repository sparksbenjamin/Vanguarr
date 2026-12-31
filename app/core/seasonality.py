"""Out-of-season damping for Christmas titles (V-041 follow-up F3).

Judge first: a seasonal title that is only interesting around Christmas ranks high in
January. The rule here is measured on a replay before anything ships.

Signal (data-driven from the facts already stored, never a title list)
-----------------------------------------------------------------------
A title counts as a Christmas title when either

* its own title, its collection name or one of its genres says so (``christmas``, ``xmas``,
  ``x-mas``, ``santa``), or
* a stored Christmas keyword is backed by the overview (the overview also says Christmas).

An incidental keyword alone is not enough, and the generic words ``holiday(s)`` and
``new year`` are not evidence by themselves: titles such as Coco or Forrest Gump carry them
without being Christmas films.

Season window
-------------
From 1 November to 1 January inclusive in the server's local time zone of the date the list
is being built for: the judge replay's cutoff in a replay, the current time in production.
January 2 onwards is out of season.

Rule
----
Outside the season a Christmas title's score has ``OUT_OF_SEASON_PENALTY`` subtracted. The
recipe total is the sum of six group z-scores, each clipped at 4.0, so the full span is
-24..+24; the penalty equals that full span (48.0), which pushes an out-of-season Christmas
title to the bottom of any ordinary list. Ranking uses the damped score; the raw group
contributions stay as they are.

Personal exemption
------------------
A person whose own real viewing history already includes a Christmas title watched outside
the season (for example in summer) has shown they watch Christmas titles out of season; no
penalty is applied to their list.

Product rule
------------
``Settings.seasonal_damping_enabled`` (default False) is the switch, wired only through the
V-041 recipe list path (``app/core/v041_lists.py`` passes ``damp_out_of_season=True`` to
``v041_scoring.score_recipe``). Nothing changes while the switch is off. The judge variant
``v041_recipe_seasonal`` (``app/core/scoring.py``) and the ``replay-v041`` variant of the
same name measure the rule on an export before it ships.
"""

from __future__ import annotations

from datetime import datetime, tzinfo
import re
from typing import Any, Iterable, Sequence
from zoneinfo import ZoneInfo

# Christmas word family: only terms that name Christmas itself. Generic "holiday" and
# "new year" are deliberately absent: they matched scores of ordinary films.
CHRISTMAS_TERMS: tuple[str, ...] = (
    "christmas",
    "xmas",
    "x-mas",
    "santa",
    "santa claus",
    "secret santa",
)

# Kept for callers/tests that refer to the term family by its older name.
SEASONAL_TERMS = CHRISTMAS_TERMS

# In-season calendar months (November and December; 1 January is handled by day).
SEASON_MONTHS = frozenset({11, 12})

# Score subtraction for a Christmas title outside the season. The recipe total spans the six
# clipped group z-scores: 6 * 4.0 = 24 in each direction, so the full span is 48.0.
OUT_OF_SEASON_PENALTY = 48.0

_WORD_RE = re.compile(r"[a-z0-9']+")


def _normalize_words(text: Any) -> str:
    tokens = _WORD_RE.findall(str(text or "").casefold().replace("_", " "))
    return " ".join(tokens)


_NORMALIZED_TERMS: tuple[str, ...] = tuple(_normalize_words(term) for term in CHRISTMAS_TERMS)


def has_christmas_term(text: Any) -> bool:
    """True when the text contains a Christmas term as whole words."""
    normalized = _normalize_words(text)
    if not normalized:
        return False
    padded = f" {normalized} "
    return any(f" {term} " in padded for term in _NORMALIZED_TERMS)


# Backwards-compatible alias.
has_seasonal_term = has_christmas_term


def _string_values(value: Any) -> list[str]:
    if isinstance(value, (list, tuple)):
        return [str(item) for item in value if isinstance(item, (str, int, float))]
    if isinstance(value, str) and value:
        return [value]
    return []


def _keyword_has_holiday_word(keyword: Any) -> bool:
    words = _normalize_words(keyword).split()
    return "holiday" in words or "holidays" in words


def is_seasonal_title(title: dict[str, Any], facts: dict[str, Any]) -> bool:
    """Data-driven Christmas detection from stored TMDb facts and the library title.

    Direct evidence: the title words, the collection name, or a genre says Christmas.
    Backed evidence: an overview that says Christmas plus either a stored Christmas keyword
    or a stored holiday/holidays keyword (which catches Home Alone 1/2 and It's a Wonderful
    Life). An overview alone, a generic keyword without an overview, and an unbacked
    keyword never count.
    """
    title_data = title if isinstance(title, dict) else {}
    facts_data = facts if isinstance(facts, dict) else {}

    direct_texts: list[Any] = [
        title_data.get("title"),
        facts_data.get("collection_name"),
        title_data.get("collection_name"),
    ]
    direct_texts.extend(_string_values(facts_data.get("genres")))
    direct_texts.extend(_string_values(title_data.get("genres")))
    if any(has_christmas_term(text) for text in direct_texts):
        return True

    keywords = _string_values(facts_data.get("keywords"))
    overview = facts_data.get("overview") or title_data.get("overview") or ""
    if not has_christmas_term(overview):
        return False
    if any(has_christmas_term(keyword) for keyword in keywords):
        return True
    return any(_keyword_has_holiday_word(keyword) for keyword in keywords)


def resolve_timezone(tz: str | tzinfo | None) -> tzinfo | None:
    """Resolve the server time zone setting ('TZ') to a tzinfo; None means system local."""
    if tz is None or tz == "":
        return None
    if isinstance(tz, str):
        return ZoneInfo(tz)
    return tz


def is_in_season(reference_ts: float | None, *, tz: str | tzinfo | None = None) -> bool:
    """Whether a reference timestamp falls in 1 November .. 1 January inclusive.

    The date is taken in the server's time zone setting (``tz``; system local when None).
    A missing timestamp never damps: without a date there is no out-of-season state.
    """
    if not reference_ts or reference_ts <= 0:
        return True
    zone = resolve_timezone(tz)
    if zone is None:
        moment = datetime.fromtimestamp(float(reference_ts))
    else:
        moment = datetime.fromtimestamp(float(reference_ts), tz=zone)
    return moment.month in SEASON_MONTHS or (moment.month == 1 and moment.day == 1)


def seasonal_flags(
    titles: Sequence[dict[str, Any]],
    facts: Sequence[dict[str, Any]],
) -> list[bool]:
    """Per-title Christmas flag, in index order."""
    count = len(titles)
    flags: list[bool] = []
    for position in range(count):
        title = titles[position] if position < len(titles) and isinstance(titles[position], dict) else {}
        fact = facts[position] if position < len(facts) and isinstance(facts[position], dict) else {}
        flags.append(is_seasonal_title(title, fact))
    return flags


def seasonal_penalties(
    titles: Sequence[dict[str, Any]],
    facts: Sequence[dict[str, Any]],
    reference_ts: float | None,
    *,
    tz: str | tzinfo | None = None,
) -> list[float]:
    """Per-title score penalty: the full-span penalty for Christmas titles out of season."""
    count = len(titles)
    if is_in_season(reference_ts, tz=tz):
        return [0.0] * count
    flags = seasonal_flags(titles, facts)
    return [OUT_OF_SEASON_PENALTY if flag else 0.0 for flag in flags]


def watched_holidays_out_of_season(
    stamps: Iterable[float],
    *,
    tz: str | tzinfo | None = None,
) -> bool:
    """True when any of the given real viewing stamps falls outside the season."""
    return any(not is_in_season(stamp, tz=tz) for stamp in stamps)


def damp_scores(scores: Sequence[float], penalties: Sequence[float]) -> list[float]:
    """Subtract per-title penalties from scores."""
    return [
        float(score) - (float(penalties[index]) if index < len(penalties) else 0.0)
        for index, score in enumerate(scores)
    ]


__all__ = [
    "CHRISTMAS_TERMS",
    "OUT_OF_SEASON_PENALTY",
    "SEASONAL_TERMS",
    "SEASON_MONTHS",
    "damp_scores",
    "has_christmas_term",
    "has_seasonal_term",
    "is_in_season",
    "is_seasonal_title",
    "seasonal_flags",
    "resolve_timezone",
    "seasonal_penalties",
    "watched_holidays_out_of_season",
]
