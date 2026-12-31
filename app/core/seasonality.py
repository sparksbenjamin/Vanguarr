"""Out-of-season damping for holiday titles (V-041 follow-up F3).

Judge first: a seasonal title that is only interesting around Christmas ranks high in
January. The rule here is measured on a replay before anything ships.

Signal (data-driven from the facts already stored, never a title list)
-----------------------------------------------------------------------
A title is seasonal when one of its stored TMDb keywords, stored genres, the library title's
own words, or its TMDb collection name contains a term from ``SEASONAL_TERMS`` (the
Christmas / Xmas / Santa Claus / holiday(s) / New Year family).

Season window
-------------
November and December (``SEASON_MONTHS``) of the date the list is being built for: the
judge replay's cutoff in a replay, the current time in production. January is out of season.

Rule
----
Outside the season a seasonal title's score has ``OUT_OF_SEASON_PENALTY`` subtracted.
Recipe scores are totals of six group z-scores (each group contribution is clipped at 4.0),
so a penalty of 1.0 is a quarter of one group's full range: enough to drop a holiday title
behind an otherwise similar title without wiping out a much stronger match. Ranking uses
the damped score; the raw group contributions stay as they are.

Product rule
------------
``Settings.seasonal_damping_enabled`` (default False) is the switch, wired only through the
V-041 recipe list path (``app/core/v041_lists.py`` passes ``damp_out_of_season=True`` to
``v041_scoring.score_recipe``). Nothing changes while the switch is off. The judge variant
``v041_recipe_seasonal`` (``app/core/scoring.py``) and the ``replay-v041`` variant of the
same name measure the rule on an export before it ships.
"""

from __future__ import annotations

from datetime import datetime, timezone
import re
from typing import Any, Sequence

# Seasonal term family: Christmas and the holiday season around it.
SEASONAL_TERMS: tuple[str, ...] = (
    "christmas",
    "xmas",
    "x-mas",
    "christmas eve",
    "christmas tree",
    "christmas party",
    "secret santa",
    "santa claus",
    "holiday",
    "holidays",
    "new year",
    "new year's eve",
    "new years eve",
)

# Months (UTC) that count as in season: November and December.
SEASON_MONTHS = frozenset({11, 12})

# Score subtraction for a seasonal title outside the season (recipe score units).
OUT_OF_SEASON_PENALTY = 1.0

_WORD_RE = re.compile(r"[a-z0-9']+")


def _normalize_words(text: Any) -> str:
    tokens = _WORD_RE.findall(str(text or "").casefold().replace("_", " "))
    return " ".join(tokens)


_NORMALIZED_TERMS: tuple[str, ...] = tuple(_normalize_words(term) for term in SEASONAL_TERMS)


def has_seasonal_term(text: Any) -> bool:
    """True when the text contains a seasonal term as whole words."""
    normalized = _normalize_words(text)
    if not normalized:
        return False
    padded = f" {normalized} "
    return any(f" {term} " in padded for term in _NORMALIZED_TERMS)


def is_seasonal_title(title: dict[str, Any], facts: dict[str, Any]) -> bool:
    """Data-driven seasonality from stored TMDb facts and the title itself."""
    texts: list[Any] = []
    if isinstance(facts, dict):
        for field in ("keywords", "genres"):
            values = facts.get(field)
            if isinstance(values, (list, tuple)):
                texts.extend(values)
        texts.append(facts.get("collection_name"))
    if isinstance(title, dict):
        genres = title.get("genres")
        if isinstance(genres, (list, tuple)):
            texts.extend(genres)
        texts.append(title.get("title"))
    return any(has_seasonal_term(text) for text in texts)


def is_in_season(reference_ts: float | None) -> bool:
    """Whether a reference timestamp falls in November or December (UTC).

    A missing timestamp never damps: without a date there is no out-of-season state.
    """
    if not reference_ts or reference_ts <= 0:
        return True
    moment = datetime.fromtimestamp(float(reference_ts), tz=timezone.utc)
    return moment.month in SEASON_MONTHS


def seasonal_penalties(
    titles: Sequence[dict[str, Any]],
    facts: Sequence[dict[str, Any]],
    reference_ts: float | None,
) -> list[float]:
    """Per-title score penalty: OUT_OF_SEASON_PENALTY for seasonal titles outside Nov-Dec."""
    count = len(titles)
    if is_in_season(reference_ts):
        return [0.0] * count
    penalties: list[float] = []
    for index in range(count):
        title = titles[index] if index < len(titles) and isinstance(titles[index], dict) else {}
        fact = facts[index] if index < len(facts) and isinstance(facts[index], dict) else {}
        penalties.append(OUT_OF_SEASON_PENALTY if is_seasonal_title(title, fact) else 0.0)
    return penalties


def damp_scores(scores: Sequence[float], penalties: Sequence[float]) -> list[float]:
    """Subtract per-title penalties from scores."""
    return [
        float(score) - (float(penalties[index]) if index < len(penalties) else 0.0)
        for index, score in enumerate(scores)
    ]


__all__ = [
    "OUT_OF_SEASON_PENALTY",
    "SEASONAL_TERMS",
    "SEASON_MONTHS",
    "damp_scores",
    "has_seasonal_term",
    "is_in_season",
    "is_seasonal_title",
    "seasonal_penalties",
]
