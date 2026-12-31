"""Profile manifest and summary file storage."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote


# Keep the service logger name so existing log output is unchanged.
logger = logging.getLogger("vanguarr.service")


class ProfileStore:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)

    def json_path_for(self, username: str) -> Path:
        safe_name = quote(username, safe="-_.")
        return self.root / f"{safe_name}.json"

    def summary_path_for(self, username: str) -> Path:
        safe_name = quote(username, safe="-_.")
        return self.root / f"{safe_name}.txt"

    def path_for(self, username: str) -> Path:
        return self.json_path_for(username)

    def list_profiles(self) -> list[str]:
        json_profiles = {unquote(path.stem) for path in self.root.glob("*.json")}
        text_profiles = {unquote(path.stem) for path in self.root.glob("*.txt")}
        return sorted(json_profiles | text_profiles)

    def read_payload(self, username: str) -> dict[str, Any]:
        json_path = self.json_path_for(username)
        if json_path.exists():
            try:
                payload = json.loads(json_path.read_text(encoding="utf-8"))
                if isinstance(payload, dict):
                    return self._normalize_payload(username, payload)
            except json.JSONDecodeError:
                logger.warning("Profile JSON is invalid for user=%s path=%s", username, json_path)

        summary_path = self.summary_path_for(username)
        if summary_path.exists():
            return self.legacy_payload(username, summary_path.read_text(encoding="utf-8"))

        return self.default_payload(username)

    def read_payload_text(self, username: str) -> str:
        return json.dumps(self.read_payload(username), indent=2, ensure_ascii=True)

    def read_summary(self, username: str) -> str:
        payload = self.read_payload(username)
        summary = str(payload.get("summary_block") or "").strip()
        return summary or self.default_block(username)

    def write_payload(self, username: str, payload: dict[str, Any]) -> tuple[Path, Path]:
        normalized = self._normalize_payload(username, payload)
        json_path = self.json_path_for(username)
        summary_path = self.summary_path_for(username)

        json_body = json.dumps(normalized, indent=2, ensure_ascii=True).strip()
        if json_body:
            json_body += "\n"
        json_path.write_text(json_body, encoding="utf-8")

        summary_body = str(normalized.get("summary_block") or "").strip()
        if summary_body:
            summary_body += "\n"
        summary_path.write_text(summary_body, encoding="utf-8")

        return json_path, summary_path

    def _normalize_payload(self, username: str, payload: dict[str, Any]) -> dict[str, Any]:
        normalized = self.default_payload(username)
        normalized.update(payload)
        normalized["profile_version"] = str(normalized.get("profile_version") or "v5")
        normalized["username"] = username
        summary = str(normalized.get("summary_block") or "").strip()
        normalized["summary_block"] = summary or self.default_block(username)
        return normalized

    @classmethod
    def default_payload(cls, username: str) -> dict[str, Any]:
        return {
            "profile_version": "v5",
            "profile_state": "default",
            "enabled": True,
            "username": username,
            "generated_at": None,
            "history_count": 0,
            "unique_titles": 0,
            "top_titles": [],
            "top_genres": [],
            "ranked_genres": [],
            "primary_genres": [],
            "secondary_genres": [],
            "recent_genres": [],
            "recent_momentum": [],
            "repeat_titles": [],
            "favorite_titles": [],
            "favorite_genres": [],
            "favorite_signal_count": 0,
            "format_preference": {"preferred": "balanced", "movie_plays": 0, "tv_plays": 0},
            "release_year_preference": {"bias": "balanced", "average_year": None},
            "average_top_rating": None,
            "genre_focus_share": 0.0,
            "discovery_lanes": [],
            "adjacent_genres": [],
            "adjacent_themes": [],
            "seer_adjacent_titles": [],
            "seer_adjacent_genres": [],
            "similar_users": [],
            "similar_user_genres": [],
            "similar_user_titles": [],
            "seed_lanes": [],
            "explicit_feedback": {
                "liked_titles": [],
                "disliked_titles": [],
                "liked_genres": [],
                "disliked_genres": [],
            },
            "blocked_titles": [],
            "profile_exclusions": [],
            "operator_notes": "",
            "heart_requests": {
                "mode": "off",
                "seer_user_id": None,
                "weekly_limit": 5,
                "baseline_at": None,
                "baseline_item_ids": [],
            },
            "request_outcome_insights": {
                "counts": {},
                "positive_titles": [],
                "negative_titles": [],
                "positive_genres": [],
                "negative_genres": [],
                "recent_outcomes": [],
            },
            "profile_review": {
                "health_score": 0,
                "health_status": "unknown",
                "confidence": "low",
                "freshness": "unknown",
                "warnings": [],
                "strengths": [],
                "changed_fields": [],
                "diff_summary": [],
                "evidence": {},
                "summary": "",
                "last_reviewed_at": None,
            },
            "top_keywords": [],
            "favorite_people": [],
            "preferred_brands": [],
            "favorite_collections": [],
            "summary_block": cls.default_block(username),
        }

    @classmethod
    def legacy_payload(cls, username: str, summary_text: str) -> dict[str, Any]:
        payload = cls.default_payload(username)
        payload["profile_state"] = "legacy_text"
        summary = summary_text.strip()
        if summary:
            payload["summary_block"] = summary
            payload["legacy_summary_text"] = summary
        return payload

    @staticmethod
    def is_structured_payload(payload: dict[str, Any]) -> bool:
        if str(payload.get("profile_state") or "") in {"default", "legacy_text"}:
            return False
        return int(payload.get("history_count") or 0) > 0 or bool(payload.get("favorite_titles"))

    @staticmethod
    def default_block(username: str) -> str:
        return f"""[VANGUARR_PROFILE_SUMMARY_V1]
User: {username}
Core Interests:
- Insufficient viewing history.
Recent Momentum:
- No recent signals captured yet.
Taste Signals:
- Code-driven profile will strengthen as more viewing data arrives.
Avoidance Signals:
- No reliable user-specific avoidance signal yet.
Request Bias:
- Stay conservative until more evidence is available.
"""
