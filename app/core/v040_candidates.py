from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime, timezone
import math
import re
from typing import Any

from app.core.services import VanguarrService


def _parse_timestamp(value: Any) -> float:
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


CANDIDATE_SOURCES: tuple[str, ...] = (
    "franchise_cast_theme",
    "tmdb_recommendations",
    "similar_taste_people",
    "household",
    "popular",
    "new",
)
OVERVIEW_STOPWORDS = {
    "the", "and", "for", "with", "that", "this", "from", "into", "when", "where",
    "their", "there", "they", "them", "then", "than", "have", "has", "was", "were",
    "will", "would", "could", "should", "after", "before", "about", "over", "under",
    "also", "his", "her", "him", "she", "he", "its", "not", "but", "all", "one",
    "two", "who", "what", "which", "while", "more", "most", "some", "very", "just",
    "like", "can", "are", "is", "an", "as", "at", "by", "in", "of", "on", "or",
    "to", "a", "be", "do", "does", "did",
}


def candidate_identity(candidate: dict[str, Any]) -> tuple[str, str]:
    return (
        str(candidate.get("media_type") or ""),
        str(candidate.get("title") or "").casefold(),
    )


def history_identity(item: dict[str, Any]) -> tuple[str, str] | None:
    media_type = VanguarrService._map_history_media_type(item.get("Type"))
    if media_type not in {"movie", "tv"}:
        return None
    title = VanguarrService._seed_title(item, media_type).strip()
    if not title:
        return None
    return media_type, title.casefold()


def _event_timestamp(item: dict[str, Any]) -> float:
    user_data = item.get("UserData") if isinstance(item.get("UserData"), dict) else {}
    return _parse_timestamp(user_data.get("LastPlayedDate") or item.get("LastPlayedDate"))


def _metadata_map(metadata: Any) -> dict[str, dict[str, Any]]:
    if not isinstance(metadata, dict):
        return {}
    items = metadata.get("items")
    source = items if isinstance(items, dict) else metadata
    return {str(key): value for key, value in source.items() if isinstance(value, dict)}


def _item_keys(item: dict[str, Any]) -> list[str]:
    keys: list[str] = []
    for key in (
        item.get("_library_item_id"),
        item.get("Id"),
        item.get("SeriesId"),
        item.get("id"),
    ):
        if key is not None and str(key).strip():
            keys.append(str(key).strip())
    external_ids = item.get("external_ids") if isinstance(item.get("external_ids"), dict) else {}
    provider_ids = item.get("ProviderIds") if isinstance(item.get("ProviderIds"), dict) else {}
    for value in (
        external_ids.get("tmdb"),
        provider_ids.get("Tmdb"),
        external_ids.get("imdb"),
        provider_ids.get("Imdb"),
    ):
        if value is not None and str(value).strip():
            keys.append(str(value).strip())
    return list(dict.fromkeys(keys))


def metadata_for_item(item: dict[str, Any], metadata_map: dict[str, dict[str, Any]]) -> dict[str, Any]:
    for key in _item_keys(item):
        value = metadata_map.get(key)
        if value:
            return value
    return {}


def _tokens(text: Any) -> list[str]:
    words = re.findall(r"[a-z0-9]+", str(text or "").lower())
    return [word for word in words if len(word) >= 3 and word not in OVERVIEW_STOPWORDS]


def _feature_counter(item: dict[str, Any], metadata: dict[str, Any]) -> Counter[tuple[str, str]]:
    features: Counter[tuple[str, str]] = Counter()
    genres = metadata.get("genres") or metadata.get("Genres") or item.get("Genres") or item.get("genres") or []
    if isinstance(genres, list):
        for genre in genres:
            cleaned = str(genre).strip().casefold()
            if cleaned:
                features[("g", cleaned)] += 1
    overview = metadata.get("overview") or metadata.get("Overview") or item.get("Overview") or item.get("overview") or ""
    for token in _tokens(overview):
        features[("o", token)] += 1
    if metadata:
        keyword_values = metadata.get("keywords") or metadata.get("kw") or []
        for value in keyword_values if isinstance(keyword_values, list) else []:
            cleaned = str(value).strip().casefold()
            if cleaned:
                features[("k", cleaned)] += 1
        cast_values = metadata.get("cast") or metadata.get("featured_people") or []
        for value in cast_values if isinstance(cast_values, list) else []:
            cleaned = str(value).strip().casefold()
            if cleaned:
                features[("c", cleaned)] += 1
        crew_values = metadata.get("crew") or metadata.get("brands") or metadata.get("production_companies") or []
        for value in crew_values if isinstance(crew_values, list) else []:
            cleaned = str(value).strip().casefold()
            if cleaned:
                features[("d", cleaned)] += 1
        collection = metadata.get("collection") or metadata.get("collection_name") or metadata.get("coll")
        if collection:
            features[("f", str(collection).strip().casefold())] += 3
    return features


def _liked_title_weights(
    username: str,
    history: list[dict[str, Any]],
    hearts: list[dict[str, Any]],
    cutoff: float | None,
    *,
    users: list[dict[str, Any]] | None = None,
) -> tuple[dict[tuple[str, str], float], dict[tuple[str, str], list[dict[str, Any]]]]:
    events = [
        (stamp, item, identity)
        for item in history
        if isinstance(item, dict)
        for stamp in [_event_timestamp(item)]
        for identity in [history_identity(item)]
        if identity is not None and (cutoff is None or stamp <= cutoff)
    ]
    if not events:
        return {}, {}
    timestamps = [stamp for stamp, _item, _identity in events if stamp > 0]
    anchor = cutoff if cutoff is not None else (max(timestamps) if timestamps else 0.0)
    counts: Counter[tuple[str, str]] = Counter()
    last: dict[tuple[str, str], float] = {}
    items: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for stamp, item, identity in events:
        counts[identity] += 1
        last[identity] = max(last.get(identity, 0.0), stamp)
        items[identity].append(item)
    weights: dict[tuple[str, str], float] = {}
    for identity, count in counts.items():
        age_days = max(0.0, (anchor - last.get(identity, 0.0)) / 86400.0) if anchor > 0 else 0.0
        weights[identity] = (0.5 ** (age_days / 180.0)) * (1.0 + math.log1p(min(count, 20))) + 0.05
    for item in hearts:
        if not isinstance(item, dict):
            continue
        identity = history_identity(item)
        if identity is None:
            continue
        weights[identity] = weights.get(identity, 0.0) + 1.5
        items[identity].append(item)
    return weights, items


def _candidate_tmdb(candidate: dict[str, Any], metadata: dict[str, Any]) -> str:
    for value in (
        metadata.get("tmdb"),
        (candidate.get("external_ids") or {}).get("tmdb") if isinstance(candidate.get("external_ids"), dict) else None,
    ):
        if value is not None and str(value).strip():
            return str(value).strip()
    return ""


def _tf_idf_docs(
    candidates: list[dict[str, Any]],
    metadata_map: dict[str, dict[str, Any]],
) -> tuple[
    dict[tuple[str, str], dict[tuple[str, str], float]],
    dict[tuple[str, str], float],
    Counter[tuple[str, str]],
    int,
]:
    raw_docs: dict[tuple[str, str], Counter[tuple[str, str]]] = {}
    df: Counter[tuple[str, str]] = Counter()
    for candidate in candidates:
        identity = candidate_identity(candidate)
        metadata = metadata_for_item(candidate, metadata_map)
        features = _feature_counter(candidate, metadata)
        raw_docs[identity] = features
        for feature in features:
            df[feature] += 1
    document_count = max(1, len(raw_docs))
    docs: dict[tuple[str, str], dict[tuple[str, str], float]] = {}
    norms: dict[tuple[str, str], float] = {}
    for identity, features in raw_docs.items():
        weighted: dict[tuple[str, str], float] = {}
        for feature, count in features.items():
            inverse_document_frequency = math.log((document_count + 1) / (df[feature] + 1)) + 1.0
            weighted[feature] = count * inverse_document_frequency
        norm = math.sqrt(sum(value * value for value in weighted.values())) or 1.0
        docs[identity] = weighted
        norms[identity] = norm
    return docs, norms, df, document_count


def _metadata_records(
    history_by_identity: dict[tuple[str, str], list[dict[str, Any]]],
    metadata_map: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for identity, items in history_by_identity.items():
        metadata = {}
        for item in items:
            metadata = metadata_for_item(item, metadata_map)
            if metadata:
                break
        tmdb = ""
        if metadata:
            tmdb = _candidate_tmdb({}, metadata)
        if not tmdb:
            for item in items:
                provider = item.get("ProviderIds") if isinstance(item.get("ProviderIds"), dict) else {}
                if provider.get("Tmdb"):
                    tmdb = str(provider["Tmdb"]).strip()
                    break
        records.append(
            {
                "identity": identity,
                "metadata": metadata,
                "tmdb": tmdb,
                "items": items,
            }
        )
    return records


def candidate_source_scores(
    candidates: list[dict[str, Any]],
    *,
    context: dict[str, Any],
) -> dict[tuple[str, str], dict[str, float]]:
    """Score every candidate against each candidate source, recording every source.

    Optional TMDb metadata and MovieLens similarity are used when present. Everything
    degrades cleanly to overview/genre/year features, household, popularity and newness.
    """

    username = str(context.get("username") or "")
    history = context.get("history") if isinstance(context.get("history"), list) else []
    hearts = context.get("hearts") if isinstance(context.get("hearts"), list) else []
    cutoff_raw = context.get("cutoff")
    cutoff = float(cutoff_raw) if cutoff_raw is not None else None
    metadata_map = _metadata_map(context.get("metadata"))
    users = context.get("users") if isinstance(context.get("users"), list) else []
    movielens = context.get("movielens")

    scores: dict[tuple[str, str], dict[str, float]] = {
        candidate_identity(candidate): {source: 0.0 for source in CANDIDATE_SOURCES}
        for candidate in candidates
    }
    if not candidates:
        return scores

    liked_weights, liked_items = _liked_title_weights(username, history, hearts, cutoff, users=users)
    liked_records = _metadata_records(liked_items, metadata_map)

    # franchise / cast / theme neighbour source: weighted feature cosine similarity
    candidate_docs, candidate_norms, feature_df, document_count = _tf_idf_docs(
        candidates, metadata_map
    )
    feature_profile: Counter[tuple[str, str]] = Counter()
    for record in liked_records:
        identity = record["identity"]
        weight = float(liked_weights.get(identity, 0.0))
        features = _feature_counter(record["items"][-1] if record["items"] else {}, record["metadata"])
        for feature, count in features.items():
            df = feature_df.get(feature, 0)
            inverse_document_frequency = math.log((document_count + 1) / (df + 1)) + 1.0
            feature_profile[feature] += weight * count * inverse_document_frequency
    for identity, doc in candidate_docs.items():
        score = sum(
            value * feature_profile.get(feature, 0.0)
            for feature, value in doc.items()
        ) / candidate_norms.get(identity, 1.0)
        scores[identity]["franchise_cast_theme"] = round(score, 9)

    # TMDb recommendation lists around liked titles (and liked titles in candidate rec lists)
    liked_recs: Counter[str] = Counter()
    liked_tmdb_weights: Counter[str] = Counter()
    for record in liked_records:
        identity = record["identity"]
        weight = float(liked_weights.get(identity, 0.0))
        tmdb = record["tmdb"]
        if tmdb:
            liked_tmdb_weights[tmdb] += weight
        recs = record["metadata"].get("recommendations") or record["metadata"].get("rec") or []
        if isinstance(recs, list):
            for position, rec in enumerate(recs):
                rec_key = str(rec).strip()
                if rec_key:
                    liked_recs[rec_key] += weight / math.log2(position + 2)
    for candidate in candidates:
        identity = candidate_identity(candidate)
        metadata = metadata_for_item(candidate, metadata_map)
        tmdb = _candidate_tmdb(candidate, metadata)
        score = float(liked_recs.get(tmdb, 0.0)) if tmdb else 0.0
        candidate_recs = metadata.get("recommendations") or metadata.get("rec") or []
        if isinstance(candidate_recs, list):
            for position, rec in enumerate(candidate_recs):
                score += float(liked_tmdb_weights.get(str(rec).strip(), 0.0)) / math.log2(position + 2)
        scores[identity]["tmdb_recommendations"] = round(score, 9)

    # Optional MovieLens similar-taste-people source (movies only in the prototype)
    if movielens:
        liked_movies = {
            record["tmdb"]: float(liked_weights.get(record["identity"], 0.0))
            for record in liked_records
            if record["tmdb"] and record["identity"][0] == "movie"
        }
        candidate_tmdb_ids = [
            _candidate_tmdb(candidate, metadata_for_item(candidate, metadata_map))
            for candidate in candidates
            if candidate.get("media_type") == "movie"
        ]
        similarity: dict[str, float] = {}
        if callable(movielens):
            similarity = movielens(liked_movies, [tmdb for tmdb in candidate_tmdb_ids if tmdb]) or {}
        elif isinstance(movielens, dict):
            for liked_tmdb, liked_weight in liked_movies.items():
                row = movielens.get(liked_tmdb) or movielens.get(str(liked_tmdb)) or {}
                if isinstance(row, dict):
                    for candidate_tmdb, value in row.items():
                        similarity[str(candidate_tmdb)] = similarity.get(str(candidate_tmdb), 0.0) + liked_weight * float(value)
        for candidate in candidates:
            if candidate.get("media_type") != "movie":
                continue
            identity = candidate_identity(candidate)
            tmdb = _candidate_tmdb(candidate, metadata_for_item(candidate, metadata_map))
            scores[identity]["similar_taste_people"] = round(float(similarity.get(tmdb, 0.0)), 9)

    # Household: other people's watched titles before the cutoff
    peer_counts: Counter[tuple[str, str]] = Counter()
    for peer in users:
        if not isinstance(peer, dict):
            continue
        peer_name = str(peer.get("username") or peer.get("Name") or "")
        if peer_name.casefold() == username.casefold():
            continue
        peer_history = peer.get("history") if isinstance(peer.get("history"), list) else []
        seen_peer_titles: set[tuple[str, str]] = set()
        for item in peer_history:
            if not isinstance(item, dict):
                continue
            identity = history_identity(item)
            if identity is None or identity in seen_peer_titles:
                continue
            stamp = _event_timestamp(item)
            if cutoff is not None and stamp > cutoff:
                continue
            seen_peer_titles.add(identity)
            peer_counts[identity] += 1
    for identity in scores:
        scores[identity]["household"] = float(peer_counts.get(identity, 0))

    # Popularity and newness
    newest_added = 0.0
    added_values: dict[tuple[str, str], float] = {}
    for candidate in candidates:
        identity = candidate_identity(candidate)
        metadata = metadata_for_item(candidate, metadata_map)
        added_at = _parse_timestamp(
            candidate.get("_library_added_at")
            or candidate.get("library_added_at")
            or metadata.get("date_added")
            or metadata.get("DateCreated")
        )
        if added_at <= 0:
            year = VanguarrService._parse_release_year(candidate.get("release_date") or metadata.get("year"))
            if year is not None:
                added_at = year * 365.25 * 86400.0
        added_values[identity] = added_at
        newest_added = max(newest_added, added_at)

        votes = metadata.get("votes")
        if votes is None:
            votes = candidate.get("vote_count") or candidate.get("popularity") or 0
        rating = metadata.get("avg") or metadata.get("rating") or candidate.get("rating") or 0.0
        popularity = math.log1p(max(0.0, float(votes or 0.0))) + 0.5 * max(0.0, float(rating or 0.0))
        scores[identity]["popular"] = round(popularity, 9)

    for identity, added_at in added_values.items():
        if added_at <= 0 or newest_added <= 0:
            scores[identity]["new"] = 0.0
            continue
        age_days = max(0.0, (newest_added - added_at) / 86400.0)
        scores[identity]["new"] = round(1.0 / (1.0 + age_days / 365.0), 9)

    return scores


def candidate_pick_sources(scores: dict[str, float]) -> list[str]:
    return [source for source in CANDIDATE_SOURCES if float(scores.get(source, 0.0) or 0.0) > 0.0]


def zscore_source_scores(
    scores: dict[tuple[str, str], dict[str, float]],
) -> dict[tuple[str, str], dict[str, float]]:
    normalized: dict[tuple[str, str], dict[str, float]] = {
        identity: {} for identity in scores
    }
    for source in CANDIDATE_SOURCES:
        values = [float(row.get(source, 0.0) or 0.0) for row in scores.values()]
        if not values:
            continue
        mean = sum(values) / len(values)
        variance = sum((value - mean) ** 2 for value in values) / len(values)
        std = math.sqrt(variance) or 1.0
        for identity, row in scores.items():
            normalized[identity][source] = (float(row.get(source, 0.0) or 0.0) - mean) / std
    return normalized
