from __future__ import annotations

from typing import Any, Iterable


def failed_user_names(errors: Iterable[Any], usernames: Iterable[str]) -> list[str]:
    error_texts = [str(error) for error in errors]
    names: list[str] = []
    seen: set[str] = set()
    for raw_name in usernames:
        name = str(raw_name or "").strip()
        if not name or name in seen:
            continue
        prefixes = (f"{name}:", f"{name} suggestions:")
        if any(error.startswith(prefix) for error in error_texts for prefix in prefixes):
            names.append(name)
            seen.add(name)
    return names


def failed_user_summary_suffix(errors: Iterable[Any], usernames: Iterable[str]) -> str:
    names = failed_user_names(errors, usernames)
    if not names:
        return ""
    return f" Failed users: {', '.join(names)}."
