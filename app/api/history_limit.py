from __future__ import annotations

from typing import Any


def _title_key(item: dict[str, Any]) -> tuple[str, str] | None:
    item_type = item.get("Type")
    if item_type == "Movie":
        media_type = "movie"
        title = item.get("Name")
    elif item_type in {"Series", "Episode"}:
        media_type = "tv"
        title = item.get("SeriesName") or item.get("Name")
    else:
        return None
    cleaned = str(title or "").strip()
    if not cleaned:
        return None
    return media_type, cleaned.casefold()


def trim_history_to_title_limit(
    history: list[dict[str, Any]],
    limit: int | None,
) -> list[dict[str, Any]]:
    """Keep every play for the newest `limit` distinct titles, preserving input order."""

    if limit is None:
        return list(history)
    title_limit = max(1, int(limit))
    selected_order: list[tuple[str, str]] = []
    selected: set[tuple[str, str]] = set()
    for item in history:
        key = _title_key(item)
        if key is None or key in selected:
            continue
        if len(selected_order) >= title_limit:
            break
        selected.add(key)
        selected_order.append(key)
    if not selected:
        return []
    return [item for item in history if _title_key(item) in selected]
