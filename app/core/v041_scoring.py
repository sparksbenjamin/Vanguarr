from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime, timezone
import math
import re
from typing import Any, Iterable, Sequence

from app.core import seasonality
from app.core.v041_contract import v041_share_sum
from app.core.v041_phantom import is_phantom_viewing_event


RECIPE_GROUPS: tuple[str, ...] = (
    "content",
    "people",
    "related",
    "household",
    "crowd",
    "mood",
)
GROUP_SIGNALS: dict[str, tuple[str, ...]] = {
    "content": ("themes", "description", "genre mix"),
    "people": ("people", "franchise"),
    "related": ("related, 2 steps",),
    "household": ("household",),
    "crowd": ("popular",),
    "mood": ("mood: description", "mood: genre mix", "mood: related, 2 steps"),
}
SIGNAL_CLIP = 12.0
GROUP_CLIP = 4.0
STARTER_LIMIT_PER_TYPE = 20
STOPWORDS = {
    "the", "and", "for", "with", "that", "this", "from", "into", "when", "where",
    "their", "there", "they", "them", "then", "than", "have", "has", "was", "were",
    "will", "would", "could", "should", "after", "before", "about", "over", "under",
    "also", "his", "her", "him", "she", "he", "its", "not", "but", "all", "one",
    "two", "who", "what", "which", "while", "more", "most", "some", "very", "just",
    "like", "can", "are", "is", "an", "as", "at", "by", "in", "of", "on", "or",
    "to", "a", "be", "do", "does", "did", "you", "your", "our", "out", "up", "down",
}


def slug_title(title: Any) -> str:
    return re.sub(r"[^a-z0-9]+", "-", str(title or "").casefold()).strip("-")[:80]


def title_key_for(
    *,
    media_type: str,
    tmdb_id: Any = None,
    title: Any = None,
) -> str:
    if tmdb_id not in (None, ""):
        return f"{media_type}:{tmdb_id}"
    return f"{media_type}:slug:{slug_title(title)}"


def parse_iso_timestamp(value: Any) -> float:
    if isinstance(value, (int, float)):
        return float(value) if value > 0 else 0.0
    text = str(value or "").strip()
    if not text:
        return 0.0
    normalized = text.replace("Z", "+00:00")
    normalized = re.sub(r"(\.\d{6})\d+", r"\1", normalized)
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return 0.0
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def _now_ts() -> float:
    return datetime.now(timezone.utc).timestamp()


def _tokens(text: Any) -> set[str]:
    words = re.findall(r"[a-z0-9]+", str(text or "").lower())
    return {word for word in words if len(word) >= 3 and word not in STOPWORDS}


def _features(values: Iterable[Any], *, prefix: str = "") -> set[str]:
    result: set[str] = set()
    for value in values:
        cleaned = str(value or "").strip().casefold()
        if cleaned:
            result.add(f"{prefix}{cleaned}" if prefix else cleaned)
    return result


def _zscore(values: Sequence[float]) -> list[float]:
    if not values:
        return []
    mean = sum(values) / len(values)
    variance = sum((value - mean) ** 2 for value in values) / len(values)
    if variance <= 1e-18:
        return [0.0 for _ in values]
    std = math.sqrt(variance)
    return [(value - mean) / std for value in values]


def _clip(value: float, limit: float) -> float:
    return max(-limit, min(limit, value))


class RecipeIndex:
    """Precomputed library features and related-title graph for the V-041 recipe."""

    def __init__(
        self,
        library_titles: list[dict[str, Any]],
        tmdb_facts: dict[str, dict[str, Any]] | None = None,
    ) -> None:
        facts_by_key = tmdb_facts if isinstance(tmdb_facts, dict) else {}
        deduped: dict[str, dict[str, Any]] = {}
        for raw in library_titles:
            if not isinstance(raw, dict):
                continue
            media_type = str(raw.get("media_type") or "").strip().lower()
            if media_type not in {"movie", "tv"}:
                continue
            title_key = str(raw.get("title_key") or "").strip()
            if not title_key:
                title_key = title_key_for(
                    media_type=media_type,
                    tmdb_id=raw.get("tmdb_id"),
                    title=raw.get("title"),
                )
            if title_key in deduped:
                continue
            entry = dict(raw)
            entry["media_type"] = media_type
            entry["title_key"] = title_key
            deduped[title_key] = entry
        self.titles: list[dict[str, Any]] = [
            deduped[key] for key in sorted(deduped)
        ]
        self.index_by_key: dict[str, int] = {
            title["title_key"]: index for index, title in enumerate(self.titles)
        }
        self.n = len(self.titles)
        self.media_type_by_index: list[str] = [
            str(title["media_type"]) for title in self.titles
        ]
        self.library_added_ts: list[float] = [
            parse_iso_timestamp(title.get("library_added_at")) for title in self.titles
        ]
        self.vote_counts: list[float] = []
        self.popular_signal: list[float] = []
        self.facts: list[dict[str, Any]] = []
        self.collection_keys: list[str | None] = []
        self.tmdb_index: dict[tuple[str, str], int] = {}
        self.genre_labels: list[list[str]] = []

        for index, title in enumerate(self.titles):
            title_key = str(title["title_key"])
            facts = facts_by_key.get(title_key)
            if not isinstance(facts, dict):
                facts = {}
            self.facts.append(facts)
            raw_genres = facts.get("genres")
            if not isinstance(raw_genres, list) or not raw_genres:
                raw_genres = title.get("genres") if isinstance(title.get("genres"), list) else []
            genres = [str(value).strip() for value in raw_genres if str(value).strip()]
            self.genre_labels.append(genres)
            collection_key: str | None = None
            collection_id = facts.get("collection_id")
            if collection_id not in (None, ""):
                collection_key = f"id:{collection_id}"
            else:
                collection_name = str(facts.get("collection_name") or "").strip().casefold()
                if collection_name:
                    collection_key = f"name:{collection_name}"
            self.collection_keys.append(collection_key)
            votes = facts.get("vote_count")
            if votes in (None, ""):
                votes = title.get("vote_count") or 0
            try:
                vote_count = max(0.0, float(votes or 0.0))
            except (TypeError, ValueError):
                vote_count = 0.0
            self.vote_counts.append(vote_count)
            self.popular_signal.append(math.log1p(vote_count))
            tmdb_id = title.get("tmdb_id")
            if tmdb_id in (None, ""):
                tmdb_id = facts.get("tmdb_id")
            if tmdb_id not in (None, ""):
                self.tmdb_index[(str(title["media_type"]), str(tmdb_id).strip())] = index

        self.keyword_docs = self._feature_docs(
            [
                _features(
                    facts.get("keywords") if isinstance(facts.get("keywords"), list) else []
                )
                for facts in self.facts
            ]
        )
        self.genre_docs = self._feature_docs(
            [_features(genres) for genres in self.genre_labels]
        )
        self.overview_docs = self._feature_docs(
            [
                _tokens(
                    facts.get("overview")
                    or self.titles[index].get("overview")
                    or ""
                )
                for index, facts in enumerate(self.facts)
            ]
        )
        self.people_docs = self._feature_docs(
            [self._people_features(facts) for facts in self.facts]
        )
        self.related_rows, self.related_totals = self._build_related_rows()

    @staticmethod
    def _people_features(facts: dict[str, Any]) -> set[str]:
        features: set[str] = set()
        for field, prefix in (
            ("cast_top8", "cast:"),
            ("directors", "director:"),
            ("writers", "writer:"),
            ("creators", "creator:"),
        ):
            values = facts.get(field)
            if isinstance(values, list):
                features |= _features(values, prefix=prefix)
        return features

    def _feature_docs(self, documents: list[set[str]]) -> list[dict[str, float]]:
        document_count = max(1, len(documents))
        df: Counter[str] = Counter()
        for features in documents:
            for feature in features:
                df[feature] += 1
        result: list[dict[str, float]] = []
        for features in documents:
            weighted: dict[str, float] = {}
            for feature in features:
                count = df.get(feature, 0)
                if count <= 1:
                    continue
                weighted[feature] = math.log(document_count / count)
            norm = math.sqrt(sum(value * value for value in weighted.values()))
            if norm > 0:
                weighted = {feature: value / norm for feature, value in weighted.items()}
            result.append(weighted)
        return result

    def _build_related_rows(self) -> tuple[list[dict[int, float]], list[float]]:
        symmetric: list[Counter[int]] = [Counter() for _ in range(self.n)]
        for index, facts in enumerate(self.facts):
            recommendations = facts.get("recommendations")
            if not isinstance(recommendations, list):
                continue
            media_type = self.media_type_by_index[index]
            for position, rec in enumerate(recommendations):
                if rec in (None, ""):
                    continue
                other = self.tmdb_index.get((media_type, str(rec).strip()))
                if other is None or other == index:
                    continue
                weight = 1.0 / math.log2(position + 2)
                symmetric[index][other] += weight
                symmetric[other][index] += weight
        rows: list[dict[int, float]] = []
        totals: list[float] = []
        for neighbors in symmetric:
            total = sum(neighbors.values())
            totals.append(total)
            if total <= 1e-9:
                rows.append({})
            else:
                rows.append({other: weight / total for other, weight in neighbors.items()})
        return rows, totals

    def _feature_signal(
        self,
        profile_vector: dict[str, float],
        docs: list[dict[str, float]],
    ) -> list[float]:
        if not profile_vector:
            return [0.0] * self.n
        values: list[float] = []
        for doc in docs:
            values.append(
                sum(profile_vector.get(feature, 0.0) * weight for feature, weight in doc.items())
            )
        return values

    def _related_signal(self, weights: list[float]) -> list[float]:
        # w @ (P @ P + 0.5 * P @ P @ P) with sparse row-normalized P.
        v1 = [0.0] * self.n
        for index, weight in enumerate(weights):
            if weight == 0.0:
                continue
            for other, probability in self.related_rows[index].items():
                v1[other] += weight * probability
        v2 = [0.0] * self.n
        for index, value in enumerate(v1):
            if value == 0.0:
                continue
            for other, probability in self.related_rows[index].items():
                v2[other] += value * probability
        v3 = [0.0] * self.n
        for index, value in enumerate(v2):
            if value == 0.0:
                continue
            for other, probability in self.related_rows[index].items():
                v3[other] += value * probability
        return [v2[index] + 0.5 * v3[index] for index in range(self.n)]

    def profile_signals(
        self,
        weights: list[float],
        mood_weights: list[float],
    ) -> dict[str, list[float]]:
        def feature_profile(
            weight_vector: list[float],
            docs: list[dict[str, float]],
        ) -> dict[str, float]:
            profile: dict[str, float] = defaultdict(float)
            for index, weight in enumerate(weight_vector):
                if weight == 0.0:
                    continue
                for feature, doc_weight in docs[index].items():
                    profile[feature] += weight * doc_weight
            return dict(profile)

        signals: dict[str, list[float]] = {}
        for name, docs in (
            ("themes", self.keyword_docs),
            ("description", self.overview_docs),
            ("genre mix", self.genre_docs),
            ("people", self.people_docs),
        ):
            signals[name] = self._feature_signal(
                feature_profile(weights, docs),
                docs,
            )
        collection_weights: dict[str, float] = defaultdict(float)
        for index, weight in enumerate(weights):
            key = self.collection_keys[index]
            if key is not None and weight != 0.0:
                collection_weights[key] += weight
        signals["franchise"] = [
            collection_weights.get(key, 0.0) if key is not None else 0.0
            for key in self.collection_keys
        ]
        signals["related, 2 steps"] = self._related_signal(weights)
        signals["popular"] = list(self.popular_signal)
        signals["mood: description"] = self._feature_signal(
            feature_profile(mood_weights, self.overview_docs),
            self.overview_docs,
        )
        signals["mood: genre mix"] = self._feature_signal(
            feature_profile(mood_weights, self.genre_docs),
            self.genre_docs,
        )
        signals["mood: related, 2 steps"] = self._related_signal(mood_weights)
        return signals


def _user_viewing(viewing: Any) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    if not isinstance(viewing, dict):
        return [], {}
    events = viewing.get("events") if isinstance(viewing.get("events"), list) else []
    titles = viewing.get("titles") if isinstance(viewing.get("titles"), dict) else {}
    return events, titles


def _is_real_event(event: dict[str, Any]) -> bool:
    if not isinstance(event, dict):
        return False
    if is_phantom_viewing_event(event):
        return False
    if event.get("is_tiny") or event.get("is_autoplay") or event.get("is_invalid"):
        return False
    return parse_iso_timestamp(event.get("started_at")) > 0


def _event_title_key(event: dict[str, Any]) -> str:
    title_key = str(event.get("title_key") or "").strip()
    if title_key:
        return title_key
    media_type = str(event.get("media_type") or "").strip().lower()
    if media_type not in {"movie", "tv"}:
        return ""
    return title_key_for(
        media_type=media_type,
        tmdb_id=event.get("tmdb_id"),
        title=event.get("series_name") or event.get("title"),
    )


def _event_finish_share(event: dict[str, Any]) -> float | None:
    value = event.get("finish_share")
    if value in (None, ""):
        return None
    try:
        share = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(share):
        return None
    return max(0.0, min(1.0, share))


def _real_events(
    events: list[dict[str, Any]],
    *,
    cutoff_ts: float | None,
    reference_ts: float,
) -> list[tuple[float, dict[str, Any], str]]:
    result: list[tuple[float, dict[str, Any], str]] = []
    for event in events:
        if not _is_real_event(event):
            continue
        stamp = parse_iso_timestamp(event.get("started_at"))
        if cutoff_ts is not None and not stamp < cutoff_ts:
            continue
        title_key = _event_title_key(event)
        if not title_key:
            continue
        if cutoff_ts is None and stamp > reference_ts + 86400:
            continue
        result.append((stamp, event, title_key))
    result.sort(key=lambda item: item[0])
    return result


def _watches_christmas_out_of_season(
    real_events: list[tuple[float, dict[str, Any], str]],
    index: RecipeIndex,
    season_flags: list[bool],
    *,
    tz: Any = None,
) -> bool:
    """True when a real play in the person's history is a Christmas title out of season."""
    stamps: list[float] = []
    for stamp, _event, title_key in real_events:
        position = index.index_by_key.get(title_key)
        if position is not None and season_flags[position]:
            stamps.append(stamp)
    return seasonality.watched_holidays_out_of_season(stamps, tz=tz)


def _first_real_starts(
    events: list[dict[str, Any]],
    titles: dict[str, dict[str, Any]],
) -> dict[str, float]:
    first: dict[str, float] = {}
    for event in events:
        if not _is_real_event(event):
            continue
        title_key = _event_title_key(event)
        if not title_key:
            continue
        stamp = parse_iso_timestamp(event.get("started_at"))
        if stamp <= 0:
            continue
        if title_key not in first or stamp < first[title_key]:
            first[title_key] = stamp
    for title_key, info in titles.items():
        if not isinstance(info, dict):
            continue
        stamp = parse_iso_timestamp(info.get("first_real_start"))
        if stamp <= 0:
            continue
        if title_key not in first or stamp < first[title_key]:
            first[title_key] = stamp
    return first


def _title_like_flags(
    events: list[dict[str, Any]],
    library_media_type: dict[str, str],
    *,
    cutoff_ts: float | None = None,
) -> tuple[dict[str, bool], dict[str, float]]:
    grouped: dict[str, dict[str, Any]] = {}
    for event in events:
        if not _is_real_event(event):
            continue
        stamp = parse_iso_timestamp(event.get("started_at"))
        if cutoff_ts is not None and not stamp < cutoff_ts:
            continue
        title_key = _event_title_key(event)
        if not title_key:
            continue
        media_type = library_media_type.get(title_key) or str(event.get("media_type") or "")
        if media_type not in {"movie", "tv"}:
            continue
        entry = grouped.setdefault(
            title_key,
            {"media_type": media_type, "shares": [], "episodes": {}},
        )
        share = _event_finish_share(event)
        if media_type == "movie":
            if share is not None:
                entry["shares"].append(share)
        else:
            episode_key = str(event.get("episode_key") or event.get("event_id") or "")
            if share is not None and episode_key:
                entry["episodes"].setdefault(episode_key, []).append(share)
    likes: dict[str, bool] = {}
    first_starts: dict[str, float] = {}
    for title_key, entry in grouped.items():
        if entry["media_type"] == "movie":
            total_share = v041_share_sum(entry["shares"])
            likes[title_key] = total_share is not None and total_share >= 0.5
        else:
            finished_episodes = sum(
                1
                for shares in entry["episodes"].values()
                if (v041_share_sum(shares) or 0.0) >= 0.5
            )
            likes[title_key] = finished_episodes >= 2
    for event in events:
        if not _is_real_event(event):
            continue
        stamp = parse_iso_timestamp(event.get("started_at"))
        if cutoff_ts is not None and not stamp < cutoff_ts:
            continue
        title_key = _event_title_key(event)
        if not title_key:
            continue
        first_starts[title_key] = min(first_starts.get(title_key, stamp), stamp)
    return likes, first_starts


def _profile_weights(
    index: RecipeIndex,
    events: list[dict[str, Any]],
    *,
    cutoff_ts: float | None,
    reference_ts: float,
) -> tuple[list[float], list[float], int]:
    grouped: dict[int, dict[str, Any]] = {}
    real_events = _real_events(
        events,
        cutoff_ts=cutoff_ts,
        reference_ts=reference_ts,
    )
    watched_indices: set[int] = set()
    for stamp, event, title_key in real_events:
        index_position = index.index_by_key.get(title_key)
        if index_position is None:
            continue
        watched_indices.add(index_position)
        media_type = index.media_type_by_index[index_position]
        entry = grouped.setdefault(
            index_position,
            {
                "media_type": media_type,
                "last_ts": stamp,
                "shares": [],
                "episodes": {},
            },
        )
        entry["last_ts"] = max(entry["last_ts"], stamp)
        share = _event_finish_share(event)
        if media_type == "movie":
            if share is not None:
                entry["shares"].append(share)
        else:
            episode_key = str(event.get("episode_key") or event.get("event_id") or "")
            if share is not None and episode_key:
                entry["episodes"].setdefault(episode_key, []).append(share)
    weights = [0.0] * index.n
    mood_weights = [0.0] * index.n
    for position, entry in grouped.items():
        age = max(0.0, (reference_ts - float(entry["last_ts"])) / 86400.0)
        if entry["media_type"] == "movie":
            best = v041_share_sum(entry["shares"])
            if best is not None and best >= 0.8:
                engagement = 1.0
            elif best is not None and best >= 0.5:
                engagement = 0.6
            else:
                engagement = -0.2
        else:
            finished_episodes = sum(
                1
                for shares in entry["episodes"].values()
                if (v041_share_sum(shares) or 0.0) >= 0.5
            )
            if finished_episodes == 0:
                engagement = 0.0
            else:
                engagement = math.log1p(min(finished_episodes, 30)) / math.log(3)
            if finished_episodes <= 1 and age > 21:
                engagement = -0.2
        weights[position] = engagement * (0.25 + 0.75 * (0.5 ** (age / 60.0)))
        mood_weights[position] = engagement * (0.5 ** (age / 4.0))
    return weights, mood_weights, len(watched_indices)


def _household_signal(
    index: RecipeIndex,
    household: dict[str, Any] | None,
    *,
    username: str,
    cutoff_ts: float,
    blocked: set[str],
) -> list[float]:
    signal = [0.0] * index.n
    if not isinstance(household, dict):
        return signal
    for peer, viewing in household.items():
        if str(peer).strip().casefold() == username.strip().casefold():
            continue
        events, titles = _user_viewing(viewing)
        media_types = {
            title_key: index.media_type_by_index[pos]
            for title_key, pos in index.index_by_key.items()
        }
        likes, first_starts = _title_like_flags(
            events,
            media_types,
            cutoff_ts=cutoff_ts,
        )
        for title_key, first_stamp in first_starts.items():
            if title_key in blocked:
                continue
            if not likes.get(title_key):
                continue
            if first_stamp >= cutoff_ts:
                continue
            position = index.index_by_key.get(title_key)
            if position is None:
                continue
            age_days = max(0.0, (cutoff_ts - first_stamp) / 86400.0)
            signal[position] += 0.4 + 0.6 * (0.5 ** (age_days / 30.0))
    return signal


def _starter_quality(index: RecipeIndex, position: int) -> float:
    facts = index.facts[position]
    for value in (facts.get("vote_average"), index.titles[position].get("community_rating")):
        if value in (None, ""):
            continue
        try:
            numeric = float(value)
        except (TypeError, ValueError):
            continue
        if numeric > 0:
            return numeric
    return 0.0


def _eligible_watched_positions(
    index: RecipeIndex,
    real_events: Sequence[tuple[float, dict[str, Any], str]],
    weights: Sequence[float],
) -> list[int]:
    """Watched positions that are real plays for naming: movie >=50%, show >=2 episodes."""
    shares_by_pos: dict[int, list[float]] = defaultdict(list)
    episodes_by_pos: dict[int, set[str]] = defaultdict(set)
    for _stamp, event, title_key in real_events:
        position = index.index_by_key.get(title_key)
        if position is None:
            continue
        share = _event_finish_share(event)
        if index.media_type_by_index[position] == "movie":
            if share is not None:
                shares_by_pos[position].append(share)
        else:
            episode_key = str(event.get("episode_key") or event.get("event_id") or "").strip()
            if episode_key:
                episodes_by_pos[position].add(episode_key)
    eligible: list[int] = []
    for position in range(index.n):
        if float(weights[position] or 0.0) <= 0.0:
            continue
        if index.media_type_by_index[position] == "movie":
            total = v041_share_sum(shares_by_pos.get(position, []))
            if total is not None and total >= 0.5:
                eligible.append(position)
        elif len(episodes_by_pos.get(position, set())) >= 2:
            eligible.append(position)
    return sorted(eligible, key=lambda pos: (-float(weights[pos]), pos))


def _recipe_title_name(index: RecipeIndex, position: int) -> str:
    return " ".join(str(index.titles[position].get("title") or "").split()).strip()


def _role_people(facts: dict[str, Any]) -> dict[str, list[tuple[str, str]]]:
    """Shared-person facts: top-billed cast (first 5), directors, creators; no writers."""
    out: dict[str, list[tuple[str, str]]] = {"cast": [], "director": [], "creator": []}
    cast = facts.get("cast_top8")
    if isinstance(cast, list):
        for value in cast[:5]:
            name = " ".join(str(value or "").split()).strip()
            if name:
                out["cast"].append((name.casefold(), name))
    for field, role in (("directors", "director"), ("creators", "creator")):
        values = facts.get(field)
        if not isinstance(values, list):
            continue
        for value in values:
            name = " ".join(str(value or "").split()).strip()
            if name:
                out[role].append((name.casefold(), name))
    return out


def _dedupe_title_candidates(candidates: Sequence[tuple[float, str]]) -> list[tuple[float, str]]:
    best: dict[str, tuple[float, str]] = {}
    for quality, title in candidates:
        title = " ".join(str(title or "").split()).strip()
        if not title:
            continue
        key = title.casefold()
        if key not in best or quality > best[key][0]:
            best[key] = (float(quality), title)
    return sorted(best.values(), key=lambda item: (-item[0], item[1].casefold()))


def _dedupe_reason_candidates(
    candidates: Sequence[tuple[float, str, str]],
) -> list[tuple[float, str, str]]:
    best: dict[str, tuple[float, str, str]] = {}
    for quality, reason, watched_title in candidates:
        watched_title = " ".join(str(watched_title or "").split()).strip()
        if not watched_title:
            continue
        key = watched_title.casefold()
        if key not in best or quality > best[key][0]:
            best[key] = (float(quality), reason, watched_title)
    return sorted(best.values(), key=lambda item: (-item[0], item[2].casefold(), item[1]))


def _pick_spread_title(
    candidates: Sequence[tuple[float, str]],
    used_title_counts: dict[str, int],
    eligible_count: int = 0,
    *,
    allow_exceed: bool = False,
) -> str | None:
    """Pick the strongest watched title under the 3-per-list cap, else optionally exceed."""
    del eligible_count
    ordered = _dedupe_title_candidates(candidates)
    for _quality, title in ordered:
        key = title.casefold()
        if used_title_counts.get(key, 0) < 3:
            used_title_counts[key] = used_title_counts.get(key, 0) + 1
            return title
    if allow_exceed and ordered:
        title = ordered[0][1]
        key = title.casefold()
        used_title_counts[key] = used_title_counts.get(key, 0) + 1
        return title
    return None


def _pick_spread_reason(
    candidates: Sequence[tuple[float, str, str]],
    used_title_counts: dict[str, int],
    eligible_count: int = 0,
    *,
    allow_exceed: bool = False,
) -> str | None:
    """Pick a reason keyed by watched title, under the cap, else optionally exceed."""
    del eligible_count
    ordered = _dedupe_reason_candidates(candidates)
    for _quality, reason, watched_title in ordered:
        key = watched_title.casefold()
        if used_title_counts.get(key, 0) < 3:
            used_title_counts[key] = used_title_counts.get(key, 0) + 1
            return reason
    if allow_exceed and ordered:
        return ordered[0][1]
    return None


def _recipe_reasons_for(
    index: RecipeIndex,
    position: int,
    weights: Sequence[float],
    signals: dict[str, list[float]],
    watched_positions: Sequence[int],
    used_title_counts: dict[str, int] | None = None,
    eligible_count: int = 0,
) -> list[str]:
    """One code-made reason, strongest first: franchise, related, shared person, theme.

    Only really-watched titles are offered (movie >=50%, show >=2 episodes), one reason per
    line with no semicolon chains, and no watched title is named more than 3 times in the
    person's list while another qualifying title exists. Writers/producers are ignored.
    """
    used = used_title_counts if used_title_counts is not None else {}
    shown_title = str(index.titles[position].get("title") or "").strip()
    facts = index.facts[position]
    fallback: tuple[float, str, str] | None = None  # (quality, reason, watched title)

    def choose_titles(
        candidates: Sequence[tuple[float, str]],
        reason_for: Any,
    ) -> str | None:
        nonlocal fallback
        chosen_name = _pick_spread_title(candidates, used, eligible_count, allow_exceed=False)
        if chosen_name:
            return reason_for(chosen_name)
        ordered = _dedupe_title_candidates(candidates)
        if ordered:
            quality, title_name = ordered[0]
            if fallback is None or quality > fallback[0]:
                fallback = (quality, reason_for(title_name), title_name)
        return None

    # 1. Same franchise (only eligible watched titles).
    collection = index.collection_keys[position]
    if collection is not None and float(signals["franchise"][position]) > 0.0:
        candidates: list[tuple[float, str]] = []
        for watched_pos in watched_positions:
            if watched_pos == position or index.collection_keys[watched_pos] != collection:
                continue
            name = _recipe_title_name(index, watched_pos)
            if name and name.casefold() != shown_title.casefold():
                candidates.append((float(weights[watched_pos]), name))
        chosen_reason = choose_titles(candidates, lambda n: f"Same franchise as {n}")
        if chosen_reason:
            return [chosen_reason]

    # 2. Because you watched (TMDb related / recommendation links).
    if float(signals["related, 2 steps"][position]) > 0.0:
        candidates = []
        for watched_pos in watched_positions:
            if watched_pos == position:
                continue
            probability = float(index.related_rows[watched_pos].get(position, 0.0))
            if probability <= 0.0:
                continue
            name = _recipe_title_name(index, watched_pos)
            if name and name.casefold() != shown_title.casefold():
                candidates.append((probability * float(weights[watched_pos]), name))
        chosen_reason = choose_titles(candidates, lambda n: f"Because you watched {n}")
        if chosen_reason:
            return [chosen_reason]

    # 3. Shared person: top-billed cast (first 5), director, or creator.
    if float(signals["people"][position]) > 0.0:
        shown_roles = _role_people(facts)
        shown_maps = {
            role: {key: name for key, name in people}
            for role, people in shown_roles.items()
        }
        role_weight = {"cast": 1.0, "director": 0.85, "creator": 0.7}
        candidates_person: list[tuple[float, str, str]] = []
        for watched_pos in watched_positions:
            if watched_pos == position:
                continue
            watched_name = _recipe_title_name(index, watched_pos)
            if not watched_name or watched_name.casefold() == shown_title.casefold():
                continue
            watched_roles = _role_people(index.facts[watched_pos])
            best_for_title: tuple[float, str] | None = None
            for role in ("cast", "director", "creator"):
                watched_map = {key: name for key, name in watched_roles.get(role, [])}
                shared = set(shown_maps.get(role, {})) & set(watched_map)
                for key in sorted(shared):
                    quality = float(weights[watched_pos]) * role_weight[role]
                    if role == "creator":
                        reason = f"From the creator of {watched_name}"
                    else:
                        reason = f"With {shown_maps[role][key]} from {watched_name}"
                    if best_for_title is None or quality > best_for_title[0]:
                        best_for_title = (quality, reason)
            if best_for_title is not None:
                candidates_person.append((best_for_title[0], best_for_title[1], watched_name))
        chosen_reason = _pick_spread_reason(candidates_person, used, eligible_count, allow_exceed=False)
        if chosen_reason:
            return [chosen_reason]
        ordered_people = _dedupe_reason_candidates(candidates_person)
        if ordered_people:
            quality, reason, watched_name = ordered_people[0]
            if fallback is None or quality > fallback[0]:
                fallback = (quality, reason, watched_name)

    # 4. Theme match (keywords, genres, overview themes) with a watched title.
    if (
        float(signals["themes"][position]) > 0.0
        or float(signals["genre mix"][position]) > 0.0
        or float(signals["description"][position]) > 0.0
    ):
        shown_keywords = {
            str(value).strip().casefold()
            for value in (facts.get("keywords") if isinstance(facts.get("keywords"), list) else [])
            if str(value).strip()
        }
        shown_genres = {genre.casefold() for genre in index.genre_labels[position]}
        shown_overview = index.overview_docs[position]
        candidates_theme: list[tuple[float, str]] = []
        for watched_pos in watched_positions:
            if watched_pos == position:
                continue
            watched_facts = index.facts[watched_pos]
            watched_keywords = {
                str(value).strip().casefold()
                for value in (
                    watched_facts.get("keywords")
                    if isinstance(watched_facts.get("keywords"), list)
                    else []
                )
                if str(value).strip()
            }
            watched_genres = {genre.casefold() for genre in index.genre_labels[watched_pos]}
            overview_overlap = sum(
                value * index.overview_docs[watched_pos].get(feature, 0.0)
                for feature, value in shown_overview.items()
                if feature in index.overview_docs[watched_pos]
            )
            overlap = (
                2.0 * len(shown_keywords & watched_keywords)
                + 1.0 * len(shown_genres & watched_genres)
                + 10.0 * overview_overlap
            )
            if overlap <= 0.0:
                continue
            name = _recipe_title_name(index, watched_pos)
            if name and name.casefold() != shown_title.casefold():
                candidates_theme.append((float(weights[watched_pos]) * (1.0 + overlap), name))
        chosen_reason = choose_titles(candidates_theme, lambda n: f"Because you watched {n}")
        if chosen_reason:
            return [chosen_reason]

    # When the spread cap leaves no under-cap choice, exceed the cap rather than fall
    # back to "Available in your library" while a named reason really fits.
    if fallback is not None:
        _quality, reason, watched_name = fallback
        key = watched_name.casefold()
        used[key] = used.get(key, 0) + 1
        return [reason]
    if float(signals["household"][position]) > 0.0:
        return ["Popular in the household"]
    return ["Available in your library"]


def _starter_entries(
    index: RecipeIndex,
    candidate_keys: Sequence[str],
    signals: dict[str, list[float]],
    media_type: str,
    season_penalties: Sequence[float] | None = None,
) -> list[dict[str, Any]]:
    penalties = season_penalties if season_penalties is not None else [0.0] * index.n
    positions = [
        index.index_by_key[key]
        for key in candidate_keys
        if index.media_type_by_index[index.index_by_key[key]] == media_type
    ]
    if not positions:
        return []
    household_raw = [float(signals["household"][position]) for position in positions]
    popularity_raw = [float(index.popular_signal[position]) for position in positions]
    quality_raw = [_starter_quality(index, position) for position in positions]
    household_z = _zscore(household_raw)
    popularity_z = _zscore(popularity_raw)
    quality_z = _zscore(quality_raw)
    def combined(offset: int) -> float:
        return (
            household_z[offset]
            + popularity_z[offset]
            + quality_z[offset]
            - float(penalties[positions[offset]])
        )

    order = sorted(
        range(len(positions)),
        key=lambda offset: (
            -combined(offset),
            -quality_raw[offset],
            -popularity_raw[offset],
            str(index.titles[positions[offset]].get("title") or "").casefold(),
            str(index.titles[positions[offset]]["title_key"]),
        ),
    )[:STARTER_LIMIT_PER_TYPE]
    entries: list[dict[str, Any]] = []
    for rank, offset in enumerate(order, start=1):
        position = positions[offset]
        title = index.titles[position]
        score = round(combined(offset), 9)
        reasons: list[str] = []
        if household_raw[offset] > 0:
            reasons.append("household favorite")
        if index.vote_counts[position] > 0:
            reasons.append("popular on TMDb")
        if not reasons:
            reasons.append("available in your library")
        entries.append(
            {
                "title_key": str(title["title_key"]),
                "media_type": media_type,
                "title": str(title.get("title") or ""),
                "score": score,
                "rank": rank,
                "label": "starter",
                "starter_components": {
                    "household": round(household_z[offset], 9),
                    "popularity": round(popularity_z[offset], 9),
                    "quality": round(quality_z[offset], 9),
                },
                **(
                    {"seasonal_penalty": round(float(penalties[position]), 9)}
                    if float(penalties[position]) > 0
                    else {}
                ),
                "reasons": reasons,
            }
        )
    return entries


def _group_score_for_indices(
    signals: dict[str, list[float]],
    indices: list[int],
) -> tuple[list[float], list[dict[str, float]]]:
    count = len(indices)
    totals = [0.0] * count
    contributions: list[dict[str, float]] = [dict() for _ in range(count)]
    for group in RECIPE_GROUPS:
        group_sum = [0.0] * count
        for signal_name in GROUP_SIGNALS[group]:
            raw = signals[signal_name]
            values = [float(raw[position]) for position in indices]
            z_values = _zscore(values)
            for offset, value in enumerate(z_values):
                group_sum[offset] += _clip(value, SIGNAL_CLIP)
        clamped_group = [_clip(value, SIGNAL_CLIP) for value in group_sum]
        group_z = _zscore(clamped_group)
        for offset, value in enumerate(group_z):
            contribution = _clip(value, GROUP_CLIP)
            contributions[offset][group] = contribution
            totals[offset] += contribution
    return totals, contributions


def _library_title_from_candidate(candidate: dict[str, Any]) -> dict[str, Any]:
    media_type = str(candidate.get("media_type") or "").strip().lower()
    tmdb_id = candidate.get("tmdb_id")
    if tmdb_id in (None, ""):
        external_ids = candidate.get("external_ids") if isinstance(candidate.get("external_ids"), dict) else {}
        tmdb_id = external_ids.get("tmdb")
    title = str(candidate.get("title") or "").strip()
    return {
        "title_key": str(candidate.get("title_key") or "").strip()
        or title_key_for(media_type=media_type, tmdb_id=tmdb_id, title=title),
        "media_type": media_type,
        "tmdb_id": tmdb_id,
        "title": title,
        "overview": candidate.get("overview") or candidate.get("Overview") or "",
        "genres": candidate.get("genres") or candidate.get("Genres") or [],
        "library_added_at": candidate.get("library_added_at")
        or candidate.get("_library_added_at"),
        "year": candidate.get("year"),
        "vote_count": candidate.get("vote_count"),
    }


def _extract_recipe_input(input_data: dict[str, Any], username: str) -> dict[str, Any]:
    if isinstance(input_data.get("users"), list):
        user_record: dict[str, Any] = {}
        for user in input_data["users"]:
            if isinstance(user, dict) and str(user.get("username") or "").casefold() == username.casefold():
                user_record = user
                break
        household: dict[str, Any] = {}
        raw_household = input_data.get("household_viewing")
        if isinstance(raw_household, dict):
            for peer, viewing in raw_household.items():
                if str(peer).strip().casefold() != username.casefold():
                    household[str(peer)] = viewing
        for user in input_data["users"]:
            if not isinstance(user, dict):
                continue
            name = str(user.get("username") or "").strip()
            if not name or name.casefold() == username.casefold() or name in household:
                continue
            household[name] = user.get("viewing") or user.get("viewing_record") or {}
        viewing = user_record.get("viewing") or user_record.get("viewing_record") or {}
        return {
            "username": username,
            "library_titles": input_data.get("library_titles", []),
            "allowed_title_keys": user_record.get("allowed_title_keys"),
            "blocked_title_keys": user_record.get("blocked_title_keys", []),
            "viewing": viewing,
            "household": household,
            "tmdb_facts": input_data.get("tmdb_facts", {}),
            "hearts": user_record.get("hearts", []),
        }
    return {
        "username": username,
        "library_titles": input_data.get("library_titles", []),
        "allowed_title_keys": input_data.get("allowed_title_keys"),
        "blocked_title_keys": input_data.get("blocked_title_keys", []),
        "viewing": input_data.get("viewing") or input_data.get("viewing_record") or {},
        "household": input_data.get("household") or {},
        "tmdb_facts": input_data.get("tmdb_facts", {}),
        "hearts": input_data.get("hearts", []),
    }


def _candidate_keys_for_recipe(
    index: RecipeIndex,
    *,
    allowed_title_keys: Any,
    blocked_title_keys: Any,
    watched_before_keys: set[str],
) -> list[str]:
    allowed = None
    if isinstance(allowed_title_keys, list):
        allowed = {str(key) for key in allowed_title_keys}
    blocked = {
        str(key) for key in (blocked_title_keys if isinstance(blocked_title_keys, list) else [])
    }
    keys: list[str] = []
    for title in index.titles:
        title_key = str(title["title_key"])
        if allowed is not None and title_key not in allowed:
            continue
        if title_key in blocked or title_key in watched_before_keys:
            continue
        keys.append(title_key)
    return keys


def score_recipe(
    input_data: dict[str, Any],
    *,
    username: str,
    candidate_title_keys: Sequence[str] | None = None,
    cutoff_at: str | float | None = None,
    index: RecipeIndex | None = None,
    reference_ts: float | None = None,
    blocked_override: set[str] | None = None,
    damp_out_of_season: bool = False,
    tz: Any = None,
    assign_reasons: bool = True,
) -> dict[str, Any]:
    """Score candidates with the V-041 equal-weight six-group recipe.

    ``damp_out_of_season`` (off by default) subtracts the full-span seasonality penalty from
    Christmas titles outside 1 November..1 January (server local time), unless the person's
    own history already shows Christmas viewing outside the season; see
    app/core/seasonality.py.

    ``assign_reasons`` (default True) fills one code-made reason per returned title after
    ranking in list order for standalone callers. The list refresh passes False and calls
    ``assign_list_reasons`` after it has selected the rows really stored in each list, so the
    spread cap is spent only on titles people actually see.
    """

    extracted = _extract_recipe_input(input_data, username)
    index = index or RecipeIndex(
        extracted["library_titles"],
        extracted["tmdb_facts"],
    )
    cutoff_ts = parse_iso_timestamp(cutoff_at) if cutoff_at not in (None, "") else None
    effective_reference = cutoff_ts if cutoff_ts and cutoff_ts > 0 else (
        reference_ts if reference_ts is not None else _now_ts()
    )
    if cutoff_ts is not None and cutoff_ts <= 0:
        cutoff_ts = None
    events, titles = _user_viewing(extracted["viewing"])
    real_events = _real_events(
        events,
        cutoff_ts=cutoff_ts,
        reference_ts=effective_reference,
    )
    if damp_out_of_season:
        season_flags = seasonality.seasonal_flags(index.titles, index.facts)
        if seasonality.is_in_season(effective_reference, tz=tz) or _watches_christmas_out_of_season(
            real_events, index, season_flags, tz=tz
        ):
            season_penalties = [0.0] * index.n
        else:
            season_penalties = [
                seasonality.OUT_OF_SEASON_PENALTY if flag else 0.0 for flag in season_flags
            ]
    else:
        season_penalties = [0.0] * index.n
    watched_before = {title_key for _stamp, _event, title_key in real_events}
    blocked = {
        str(key)
        for key in (
            extracted["blocked_title_keys"]
            if isinstance(extracted["blocked_title_keys"], list)
            else []
        )
    }
    if blocked_override:
        blocked |= set(blocked_override)
    allowed = extracted["allowed_title_keys"]
    if isinstance(allowed, list):
        allowed_set = {str(key) for key in allowed}
        blocked |= {key for key in index.index_by_key if key not in allowed_set}

    if candidate_title_keys is None:
        candidate_keys = _candidate_keys_for_recipe(
            index,
            allowed_title_keys=allowed,
            blocked_title_keys=list(blocked),
            watched_before_keys=watched_before,
        )
    else:
        candidate_keys = []
        seen_candidates: set[str] = set()
        for key in candidate_title_keys:
            cleaned = str(key)
            if cleaned in index.index_by_key and cleaned not in seen_candidates:
                if cleaned in blocked:
                    continue
                if cleaned in watched_before:
                    continue
                candidate_keys.append(cleaned)
                seen_candidates.add(cleaned)

    weights, mood_weights, _watched_count = _profile_weights(
        index,
        events,
        cutoff_ts=cutoff_ts,
        reference_ts=effective_reference,
    )
    really_watched_title_keys = {
        title_key for _stamp, _event, title_key in real_events
    }
    watched_count = len(really_watched_title_keys)
    signals = index.profile_signals(weights, mood_weights)
    signals["household"] = _household_signal(
        index,
        extracted["household"],
        username=username,
        cutoff_ts=effective_reference,
        blocked=blocked,
    )

    if watched_count < 3:
        starter_titles: list[dict[str, Any]] = []
        for media_type in ("movie", "tv"):
            starter_titles.extend(
                _starter_entries(index, candidate_keys, signals, media_type, season_penalties)
            )
        return {
            "schema": "vanguarr.v041.recipe_result.v1",
            "username": username,
            "cutoff_at": cutoff_at,
            "seasonal_damping": bool(damp_out_of_season),
            "thin_profile": True,
            "starter_list": True,
            "starter_limit_per_type": STARTER_LIMIT_PER_TYPE,
            "candidate_count": len(candidate_keys),
            "groups": list(RECIPE_GROUPS),
            "titles": starter_titles,
        }

    titles_out: list[dict[str, Any]] = []
    watched_positions = _eligible_watched_positions(index, real_events, weights)
    eligible_watched_count = len(
        {
            _recipe_title_name(index, pos).casefold()
            for pos in watched_positions
            if _recipe_title_name(index, pos)
        }
    )
    by_media_type: dict[str, list[str]] = defaultdict(list)
    for key in candidate_keys:
        media_type = index.media_type_by_index[index.index_by_key[key]]
        by_media_type[media_type].append(key)
    for media_type in ("movie", "tv"):
        keys = by_media_type.get(media_type, [])
        if not keys:
            continue
        indices = [index.index_by_key[key] for key in keys]
        totals, contributions = _group_score_for_indices(signals, indices)
        penalties = [float(season_penalties[indices[pos]]) for pos in range(len(keys))]
        damped_totals = seasonality.damp_scores(totals, penalties)
        ordered = sorted(range(len(keys)), key=lambda pos: (-damped_totals[pos], keys[pos]))
        ranks = {pos: rank for rank, pos in enumerate(ordered, start=1)}
        for pos, key in enumerate(keys):
            title = index.titles[indices[pos]]
            raw_signals = {
                "content": {
                    "themes": round(signals["themes"][indices[pos]], 9),
                    "description": round(signals["description"][indices[pos]], 9),
                    "genre_mix": round(signals["genre mix"][indices[pos]], 9),
                },
                "people": {
                    "people": round(signals["people"][indices[pos]], 9),
                    "franchise": round(signals["franchise"][indices[pos]], 9),
                },
                "related": round(signals["related, 2 steps"][indices[pos]], 9),
                "household": round(signals["household"][indices[pos]], 9),
                "crowd": round(signals["popular"][indices[pos]], 9),
                "mood": {
                    "description": round(signals["mood: description"][indices[pos]], 9),
                    "genre_mix": round(signals["mood: genre mix"][indices[pos]], 9),
                    "related": round(signals["mood: related, 2 steps"][indices[pos]], 9),
                },
            }
            titles_out.append(
                {
                    "title_key": key,
                    "media_type": media_type,
                    "title": str(title.get("title") or ""),
                    "score": round(damped_totals[pos], 9),
                    "rank": ranks[pos],
                    "label": "recipe",
                    "group_contributions": {
                        group: round(contributions[pos].get(group, 0.0), 9)
                        for group in RECIPE_GROUPS
                    },
                    "signal_scores": raw_signals,
                    **(
                        {"seasonal_penalty": round(penalties[pos], 9)}
                        if penalties[pos] > 0
                        else {}
                    ),
                    "reasons": [],
                }
            )
    titles_out.sort(
        key=lambda item: (
            item["media_type"],
            item["rank"],
            item["title_key"],
        )
    )
    result = {
        "schema": "vanguarr.v041.recipe_result.v1",
        "username": username,
        "cutoff_at": cutoff_at,
        "seasonal_damping": bool(damp_out_of_season),
        "thin_profile": watched_count < 3,
        "starter_list": watched_count < 3,
        "starter_limit_per_type": STARTER_LIMIT_PER_TYPE,
        "candidate_count": len(candidate_keys),
        "groups": list(RECIPE_GROUPS),
        "titles": titles_out,
    }
    context = {
        "index": index,
        "weights": weights,
        "signals": signals,
        "watched_positions": watched_positions,
        "eligible_count": eligible_watched_count,
    }
    if assign_reasons:
        reason_map = _reasons_for_keys(
            context,
            titles_out,
            [str(item["title_key"]) for item in titles_out],
        )
        for item in titles_out:
            key = str(item["title_key"])
            item["reasons"] = [reason_map.get(key, "Available in your library")]
    else:
        # The list refresh selects rows first, then calls assign_list_reasons per stored list.
        result["_reason_context"] = context
    return result


def _credit_named_watched_title(
    reason: str,
    context: dict[str, Any],
    used_title_counts: dict[str, int],
) -> None:
    index = context["index"]
    watched_positions = context.get("watched_positions") or []
    lowered = reason.casefold()
    matches: list[str] = []
    for pos in watched_positions:
        name = _recipe_title_name(index, pos)
        if not name:
            continue
        title = name.strip()
        if len(title) >= 2 and title.casefold() in lowered and title.casefold() != "":
            matches.append(title)
    if matches:
        chosen = max(matches, key=len)
        key = chosen.casefold()
        used_title_counts[key] = used_title_counts.get(key, 0) + 1


def _reasons_for_keys(
    context: dict[str, Any],
    result_titles: Sequence[dict[str, Any]],
    title_keys: Sequence[str],
    *,
    shared_reasons: dict[str, str] | None = None,
) -> dict[str, str]:
    """Build one reason per title in list order for the titles really stored."""
    index = context["index"]
    weights = context["weights"]
    signals = context["signals"]
    watched_positions = context.get("watched_positions") or []
    eligible_count = int(context.get("eligible_count") or 0)
    known_keys = {str(item.get("title_key") or "") for item in result_titles}
    used_title_counts: dict[str, int] = {}
    reasons: dict[str, str] = {}
    for raw_key in title_keys:
        key = str(raw_key)
        if key in reasons or key not in known_keys:
            continue
        if shared_reasons and key in shared_reasons:
            shared = str(shared_reasons[key])
            reasons[key] = shared
            _credit_named_watched_title(shared, context, used_title_counts)
            continue
        position = index.index_by_key.get(key)
        if position is None:
            continue
        built = _recipe_reasons_for(
            index,
            position,
            weights,
            signals,
            watched_positions,
            used_title_counts=used_title_counts,
            eligible_count=eligible_count,
        )
        reasons[key] = built[0] if built else "Available in your library"
    return reasons


def assign_list_reasons(
    result: dict[str, Any],
    title_keys: Sequence[str],
    *,
    shared_reasons: dict[str, str] | None = None,
) -> dict[str, str]:
    """Assign code-made reasons after ranking to one stored list, in list order.

    Each list uses its own spread cap count. Titles already given a reason by another list
    (passed in ``shared_reasons``) keep exactly the same reason text.
    """
    context = result.get("_reason_context")
    if not isinstance(context, dict):
        return {}
    result_titles = [item for item in (result.get("titles") or []) if isinstance(item, dict)]
    return _reasons_for_keys(
        context,
        result_titles,
        title_keys,
        shared_reasons=shared_reasons,
    )


def score_recipe_for_judge_context(
    profile_summary: dict[str, Any],
    candidates: list[dict[str, Any]],
    context: dict[str, Any] | None,
) -> list[tuple[dict[str, Any], float]]:
    """ScoringVariant ranker bridge for the existing period judge."""

    return _score_recipe_for_judge_context(profile_summary, candidates, context, damp_out_of_season=False)


def score_recipe_for_judge_context_seasonal(
    profile_summary: dict[str, Any],
    candidates: list[dict[str, Any]],
    context: dict[str, Any] | None,
) -> list[tuple[dict[str, Any], float]]:
    """Judge bridge for the v041_recipe_seasonal variant (out-of-season damping on)."""

    return _score_recipe_for_judge_context(profile_summary, candidates, context, damp_out_of_season=True)


def _score_recipe_for_judge_context(
    profile_summary: dict[str, Any],
    candidates: list[dict[str, Any]],
    context: dict[str, Any] | None,
    *,
    damp_out_of_season: bool,
) -> list[tuple[dict[str, Any], float]]:
    del profile_summary
    effective_context = context or {}
    username = str(effective_context.get("username") or "unknown")
    library_titles = [_library_title_from_candidate(candidate) for candidate in candidates]
    history = effective_context.get("history") if isinstance(effective_context.get("history"), list) else []
    viewing_events: list[dict[str, Any]] = []
    for item in history:
        if not isinstance(item, dict):
            continue
        media_type = "movie" if item.get("Type") == "Movie" else "tv"
        title = str(item.get("Name") or item.get("SeriesName") or "").strip()
        if not title:
            continue
        provider_ids = item.get("ProviderIds") if isinstance(item.get("ProviderIds"), dict) else {}
        tmdb_id = provider_ids.get("Tmdb")
        title_key = title_key_for(media_type=media_type, tmdb_id=tmdb_id, title=title)
        user_data = item.get("UserData") if isinstance(item.get("UserData"), dict) else {}
        viewing_events.append(
            {
                "event_id": f"history:{title_key}:{user_data.get('LastPlayedDate') or ''}",
                "media_type": media_type,
                "title_key": title_key,
                "episode_key": f"{title_key}:item:{item.get('Id') or title_key}",
                "started_at": user_data.get("LastPlayedDate") or item.get("LastPlayedDate"),
                "finish_share": 1.0,
                "source": "jellyfin_history",
                "is_tiny": False,
                "is_autoplay": False,
                "is_invalid": False,
            }
        )
    metadata = effective_context.get("metadata") if isinstance(effective_context.get("metadata"), dict) else {}
    facts: dict[str, dict[str, Any]] = {}
    for index, title in enumerate(library_titles):
        title_key = str(title["title_key"])
        details: dict[str, Any] = {}
        candidate = candidates[index]
        raw_details = candidate.get("tmdb_details")
        if isinstance(raw_details, dict):
            details = dict(raw_details)
        if not details:
            for key in (
                title.get("tmdb_id"),
                candidate.get("media_id"),
                candidate.get("_library_item_id"),
            ):
                if key in (None, ""):
                    continue
                found = metadata.get(str(key))
                if isinstance(found, dict):
                    details = dict(found)
                    break
        if details:
            details.setdefault("tmdb_id", title.get("tmdb_id"))
            details.setdefault("media_type", title.get("media_type"))
            for target_field, source_fields in (
                ("keywords", ("keywords", "kw")),
                ("genres", ("genres",)),
                ("cast_top8", ("cast_top8", "top_billed_cast", "cast", "featured_people")),
                ("directors", ("directors", "director")),
                ("writers", ("writers",)),
                ("creators", ("creators",)),
                ("collection_id", ("collection_id",)),
                ("collection_name", ("collection_name", "collection")),
                ("recommendations", ("recommendations", "rec")),
                ("vote_count", ("vote_count", "tmdb_vote_count", "votes")),
                ("vote_average", ("vote_average", "tmdb_vote_average", "avg")),
                ("overview", ("overview",)),
            ):
                if target_field in details:
                    continue
                for source_field in source_fields:
                    if source_field in details and details[source_field] is not None:
                        details[target_field] = details[source_field]
                        break
            facts[title_key] = details
    household: dict[str, Any] = {}
    for user in effective_context.get("users") if isinstance(effective_context.get("users"), list) else []:
        if not isinstance(user, dict):
            continue
        name = str(user.get("username") or user.get("Name") or "").strip()
        if not name or name.casefold() == username.casefold():
            continue
        peer_events: list[dict[str, Any]] = []
        for item in user.get("history") if isinstance(user.get("history"), list) else []:
            if not isinstance(item, dict):
                continue
            media_type = "movie" if item.get("Type") == "Movie" else "tv"
            title = str(item.get("Name") or item.get("SeriesName") or "").strip()
            if not title:
                continue
            provider_ids = item.get("ProviderIds") if isinstance(item.get("ProviderIds"), dict) else {}
            tmdb_id = provider_ids.get("Tmdb")
            title_key = title_key_for(media_type=media_type, tmdb_id=tmdb_id, title=title)
            user_data = item.get("UserData") if isinstance(item.get("UserData"), dict) else {}
            peer_events.append(
                {
                    "event_id": f"history:{title_key}:{user_data.get('LastPlayedDate') or ''}",
                    "media_type": media_type,
                    "title_key": title_key,
                    "episode_key": f"{title_key}:item:{item.get('Id') or title_key}",
                    "started_at": user_data.get("LastPlayedDate") or item.get("LastPlayedDate"),
                    "finish_share": 1.0,
                    "source": "jellyfin_history",
                    "is_tiny": False,
                    "is_autoplay": False,
                    "is_invalid": False,
                }
            )
        household[name] = {"events": peer_events, "titles": {}}
    recipe_input = {
        "library_titles": library_titles,
        "tmdb_facts": facts,
        "viewing": {
            "events": viewing_events,
            "titles": {},
        },
        "household": household,
        "allowed_title_keys": None,
        "blocked_title_keys": [],
    }
    result = score_recipe(
        recipe_input,
        username=username,
        candidate_title_keys=[str(title["title_key"]) for title in library_titles],
        cutoff_at=effective_context.get("cutoff"),
        damp_out_of_season=damp_out_of_season,
        tz=effective_context.get("timezone"),
    )
    scores_by_key = {item["title_key"]: item for item in result["titles"]}
    ranked: list[tuple[dict[str, Any], float]] = []
    for candidate in candidates:
        title = _library_title_from_candidate(candidate)
        title_key = str(title["title_key"])
        score_info = scores_by_key.get(title_key)
        score = float(score_info["score"]) if score_info else 0.0
        updated = dict(candidate)
        features = dict(updated.get("recommendation_features") or {})
        features["deterministic_score"] = score
        if score_info:
            features["v041_group_contributions"] = score_info.get("group_contributions", {})
            features["v041_signal_scores"] = score_info.get("signal_scores", {})
            features["v041_reasons"] = score_info.get("reasons", [])
        updated["recommendation_features"] = features
        ranked.append((updated, score))
    ranked.sort(
        key=lambda pair: (
            -pair[1],
            str(pair[0].get("title") or "").casefold(),
        )
    )
    return ranked


def rank_recipe_default(
    profile_summary: dict[str, Any],
    candidates: list[dict[str, Any]],
) -> list[tuple[dict[str, Any], float]]:
    return score_recipe_for_judge_context(profile_summary, candidates, {})


def rank_recipe_seasonal_default(
    profile_summary: dict[str, Any],
    candidates: list[dict[str, Any]],
) -> list[tuple[dict[str, Any], float]]:
    return score_recipe_for_judge_context_seasonal(profile_summary, candidates, {})


__all__ = [
    "GROUP_SIGNALS",
    "RECIPE_GROUPS",
    "RecipeIndex",
    "assign_list_reasons",
    "parse_iso_timestamp",
    "rank_recipe_default",
    "rank_recipe_seasonal_default",
    "score_recipe",
    "score_recipe_for_judge_context",
    "score_recipe_for_judge_context_seasonal",
    "slug_title",
    "title_key_for",
]
