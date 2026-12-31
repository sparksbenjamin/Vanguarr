from __future__ import annotations

from typing import Any, Iterable


def _play_count(item: dict[str, Any], user_data: dict[str, Any]) -> int | None:
    for source in (user_data, item):
        for key in ("PlayCount", "play_count"):
            if key not in source or source.get(key) in (None, ""):
                continue
            try:
                return int(source.get(key))
            except (TypeError, ValueError):
                continue
    return None


def _last_played(item: dict[str, Any], user_data: dict[str, Any]) -> str:
    for source in (user_data, item):
        for key in ("LastPlayedDate", "last_played_date", "last_played"):
            value = source.get(key)
            if value is not None and str(value).strip():
                return str(value).strip()
    return ""


def is_phantom_history_item(
    item: dict[str, Any],
    *,
    session_item_ids: Iterable[str] | None = None,
    session_series_ids: Iterable[str] | None = None,
) -> bool:
    """A history item with no play count, no last-played date and no session is not a play.

    Phantom Gelato series can arrive from Jellyfin with Played=true, PlayCount=0 and
    LastPlayedDate=null (and no episodes); they must not count as a play, profile signal
    or "already watched" exclusion. Presence of any local playback session for the item or
    series keeps it real even when the history fields are empty.
    """

    if not isinstance(item, dict):
        return False
    user_data = item.get("UserData") if isinstance(item.get("UserData"), dict) else {}
    play_count = _play_count(item, user_data)
    if play_count is not None and play_count > 0:
        return False
    if _last_played(item, user_data):
        return False
    item_ids = {str(value).strip() for value in (session_item_ids or ()) if str(value).strip()}
    series_ids = {str(value).strip() for value in (session_series_ids or ()) if str(value).strip()}
    candidate_ids = {
        str(value).strip()
        for value in (
            item.get("Id"),
            item.get("ItemId"),
            item.get("item_id"),
            item.get("SeriesId"),
            item.get("series_id"),
        )
        if str(value or "").strip()
    }
    if candidate_ids & (item_ids | series_ids):
        return False
    return True


def is_phantom_viewing_event(event: dict[str, Any]) -> bool:
    """Apply the same phantom rule to a merged viewing event."""

    if not isinstance(event, dict):
        return False
    source = str(event.get("source") or "").strip().lower()
    if source in {"playback_reporting", "active_session"} or event.get("has_session"):
        return False
    play_count = event.get("play_count", event.get("PlayCount"))
    if play_count not in (None, ""):
        try:
            if int(play_count) > 0:
                return False
        except (TypeError, ValueError):
            pass
    for key in ("last_played_date", "LastPlayedDate", "started_at"):
        if str(event.get(key) or "").strip():
            return False
    return True


def filter_phantom_history_items(
    history: Iterable[dict[str, Any]],
    *,
    session_item_ids: Iterable[str] | None = None,
    session_series_ids: Iterable[str] | None = None,
) -> list[dict[str, Any]]:
    item_ids = set(session_item_ids or ())
    series_ids = set(session_series_ids or ())
    return [
        item
        for item in history
        if isinstance(item, dict)
        and not is_phantom_history_item(
            item,
            session_item_ids=item_ids,
            session_series_ids=series_ids,
        )
    ]


__all__ = [
    "filter_phantom_history_items",
    "is_phantom_history_item",
    "is_phantom_viewing_event",
]
