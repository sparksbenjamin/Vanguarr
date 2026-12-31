from __future__ import annotations

from dataclasses import dataclass
import logging
from typing import Any

import httpx

from app.api.base import BaseAPIClient, ClientConfigError, ConnectionCheck, ExternalServiceError
from app.core.settings import Settings


logger = logging.getLogger("vanguarr.seer")


@dataclass(slots=True)
class SeerRequestResult:
    created: bool
    request_id: int | None
    status_code: int
    message: str = ""
    payload: dict[str, Any] | None = None


class SeerClient(BaseAPIClient):
    service_name = "Seer"

    def __init__(self, settings: Settings) -> None:
        super().__init__(None)
        self.settings = settings
        self._genre_cache: dict[str, dict[int, str]] = {}
        self._imdb_cache: dict[tuple[str, int], str | None] = {}
        self._cache_signature: tuple[str, str, int] | None = None
        self._refresh_connection()

    def _current_settings(self) -> Settings:
        if hasattr(self.settings, "snapshot"):
            return self.settings.snapshot()
        return self.settings

    def _refresh_connection(self) -> Settings:
        settings = self._current_settings()
        base_url = (settings.seer_base_url or "").strip().rstrip("/")
        if base_url.endswith("/api/v1"):
            base_url = base_url[:-7]

        headers = {}
        if settings.seer_api_key:
            headers["X-Api-Key"] = settings.seer_api_key

        signature = (base_url, headers.get("X-Api-Key", ""), settings.candidate_limit)
        if self._cache_signature != signature:
            self._genre_cache.clear()
            self._imdb_cache.clear()
            self._cache_signature = signature

        self._set_connection(base_url, headers=headers)
        return settings

    async def test_connection(self) -> ConnectionCheck:
        settings = self._refresh_connection()
        if not self.base_url:
            return ConnectionCheck(
                service="Seer",
                ok=False,
                detail="SEER_BASE_URL is not configured.",
            )

        status = await self._request("GET", "/api/v1/status")
        app_version = status.get("version", "unknown")

        if not settings.seer_api_key:
            return ConnectionCheck(
                service="Seer",
                ok=False,
                detail="Server is reachable, but SEER_API_KEY is missing.",
                meta={"version": app_version},
            )

        await self._request("GET", "/api/v1/request/count")
        return ConnectionCheck(
            service="Seer",
            ok=True,
            detail=f"Connected to Seer API {app_version}.",
            meta={"version": app_version},
        )

    async def get_imdb_id(self, media_type: str, media_id: int) -> str | None:
        """Resolve a TMDb id to an IMDb id (``tt…``) through the Seer detail endpoints."""
        self._refresh_connection()
        if media_type not in {"movie", "tv"}:
            return None

        key = (media_type, int(media_id))
        if key in self._imdb_cache:
            return self._imdb_cache[key]

        payload = await self._request("GET", f"/api/v1/{media_type}/{int(media_id)}")
        raw_imdb: Any = None
        if isinstance(payload, dict):
            raw_imdb = payload.get("imdbId")
            if not raw_imdb:
                external_ids = payload.get("externalIds")
                if isinstance(external_ids, dict):
                    raw_imdb = external_ids.get("imdbId")

        imdb_id = str(raw_imdb).strip() if raw_imdb else None
        if imdb_id and not imdb_id.lower().startswith("tt"):
            imdb_id = None
        self._imdb_cache[key] = imdb_id
        return imdb_id

    async def get_trending(self, page: int = 1) -> list[dict[str, Any]]:
        payload = await self._request(
            "GET",
            "/api/v1/discover/trending",
            params={"page": page},
        )
        return self._extract_results(payload)

    async def get_recommendations(self, media_type: str, media_id: int) -> list[dict[str, Any]]:
        if media_type == "movie":
            path = f"/api/v1/movie/{media_id}/recommendations"
        elif media_type == "tv":
            path = f"/api/v1/tv/{media_id}/recommendations"
        else:
            return []

        payload = await self._request("GET", path)
        return self._extract_results(payload)

    async def request_media(
        self,
        media_type: str,
        media_id: int,
        *,
        tvdb_id: int | None = None,
        seasons: list[int] | str | None = None,
        seer_user_id: int | None = None,
    ) -> SeerRequestResult:
        settings = self._refresh_connection()
        if not settings.seer_api_key:
            raise ClientConfigError("SEER_API_KEY is required to create requests.")

        body: dict[str, Any] = {"mediaType": media_type, "mediaId": media_id}
        if media_type == "tv":
            body["seasons"] = seasons if seasons is not None else [1]
            if tvdb_id is not None:
                body["tvdbId"] = tvdb_id
        request_headers = dict(self.headers)
        request_user_id = seer_user_id if seer_user_id is not None else settings.seer_request_user_id
        if request_user_id is not None:
            # Attribute the request to a Seer user without forcing admin-style request handling.
            request_headers["X-Api-User"] = str(request_user_id)

        self._require_base_url()
        try:
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                response = await client.request(
                    method="POST",
                    url=f"{self.base_url}/api/v1/request",
                    json=body,
                    headers=request_headers,
                )
        except httpx.HTTPError as exc:
            detail = str(exc).strip() or exc.__class__.__name__
            raise ExternalServiceError(f"{self.service_name} request failed: {detail}") from exc

        payload = self._decode_response_payload(response)
        request_id = self._coerce_request_id(payload)
        message = self._request_result_message(payload, response)

        if 200 <= response.status_code < 300 and request_id is not None:
            return SeerRequestResult(
                created=True,
                request_id=request_id,
                status_code=response.status_code,
                message=message,
                payload=payload if isinstance(payload, dict) else {},
            )

        if response.status_code in {202, 409} or (200 <= response.status_code < 300 and request_id is None):
            return SeerRequestResult(
                created=False,
                request_id=request_id,
                status_code=response.status_code,
                message=message or "Seer did not create a request.",
                payload=payload if isinstance(payload, dict) else {},
            )

        message = self._request_result_message(payload, response)
        raise ExternalServiceError(f"{self.service_name} returned HTTP {response.status_code}: {message[:500]}")

    async def get_request(self, request_id: int) -> dict[str, Any]:
        settings = self._refresh_connection()
        if not settings.seer_api_key:
            raise ClientConfigError("SEER_API_KEY is required to read request status.")

        payload = await self._request("GET", f"/api/v1/request/{int(request_id)}")
        return payload if isinstance(payload, dict) else {}

    async def discover_candidates(
        self,
        seed_items: list[dict[str, Any]],
        *,
        genre_seeds: list[dict[str, Any]] | None = None,
        limit: int | None = None,
        genre_limit: int | None = None,
        trending_limit: int | None = None,
    ) -> list[dict[str, Any]]:
        settings = self._refresh_connection()
        max_candidates = settings.candidate_limit if limit is None else max(0, int(limit))
        max_genre = settings.genre_candidate_limit if genre_limit is None else max(0, int(genre_limit))
        max_trending = settings.trending_candidate_limit if trending_limit is None else max(0, int(trending_limit))

        try:
            movie_genres = await self.get_genre_map("movie")
        except ExternalServiceError as exc:
            logger.warning("Seer movie genre lookup failed reason=%s", exc)
            movie_genres = {}
        try:
            tv_genres = await self.get_genre_map("tv")
        except ExternalServiceError as exc:
            logger.warning("Seer TV genre lookup failed reason=%s", exc)
            tv_genres = {}

        candidates: list[dict[str, Any]] = []
        seen: dict[tuple[str, int], dict[str, Any]] = {}

        def add_candidate(item: dict[str, Any], source: str, source_lanes: list[str]) -> bool:
            candidate = self._normalize_candidate(item, movie_genres, tv_genres, source, source_lanes)
            if not candidate:
                return False

            key = (candidate["media_type"], candidate["media_id"])
            existing = seen.get(key)
            if existing:
                if source not in existing["sources"]:
                    existing["sources"].append(source)
                for lane in source_lanes:
                    if lane not in existing["source_lanes"]:
                        existing["source_lanes"].append(lane)
                return False

            seen[key] = candidate
            candidates.append(candidate)
            return True

        per_seed_limit = max(8, min(20, max_candidates // max(1, len(seed_items) or 1)))
        for seed in seed_items:
            media_id = seed.get("media_id")
            media_type = seed.get("media_type")
            seed_title = seed.get("title") or "seed"
            seed_lanes = [
                str(lane).strip()
                for lane in seed.get("seed_lanes", [])
                if str(lane).strip()
            ] or ["top_seed"]
            if media_type not in {"movie", "tv"} or media_id is None:
                continue

            added_for_seed = 0
            try:
                recommendations = await self.get_recommendations(media_type, int(media_id))
            except ExternalServiceError as exc:
                logger.warning(
                    "Seer recommendations failed media_type=%s media_id=%s title=%s reason=%s",
                    media_type,
                    media_id,
                    seed_title,
                    exc,
                )
                recommendations = []

            for item in recommendations:
                if add_candidate(item, f"recommended:{seed_title}", seed_lanes):
                    added_for_seed += 1
                if len(candidates) >= max_candidates:
                    return candidates
                if added_for_seed >= per_seed_limit:
                    break

        genre_added = 0
        prioritized_genre_seeds = genre_seeds or []
        if prioritized_genre_seeds and max_genre > 0 and len(candidates) < max_candidates:
            per_genre_limit = max(4, min(10, max_genre // max(1, len(prioritized_genre_seeds))))
            for genre_seed in prioritized_genre_seeds:
                genre_name = str(genre_seed.get("genre_name") or "").strip()
                if not genre_name:
                    continue

                source = str(genre_seed.get("source") or f"genre:{genre_name}").strip() or f"genre:{genre_name}"
                source_lanes = [
                    str(lane).strip()
                    for lane in genre_seed.get("source_lanes", [])
                    if str(lane).strip()
                ] or ["primary_genre_seed"]
                media_types = [
                    str(raw).strip().lower()
                    for raw in genre_seed.get("media_types", [])
                    if str(raw).strip().lower() in {"movie", "tv"}
                ] or ["movie", "tv"]

                added_for_seed = 0
                for media_type in media_types:
                    genre_id = self._resolve_genre_id(
                        media_type,
                        genre_name,
                        movie_genres=movie_genres,
                        tv_genres=tv_genres,
                    )
                    if genre_id is None:
                        continue

                    page = 1
                    while len(candidates) < max_candidates and genre_added < max_genre and added_for_seed < per_genre_limit:
                        try:
                            results = await self.get_genre_discover(media_type, genre_id, page=page)
                        except ExternalServiceError as exc:
                            logger.warning(
                                "Seer genre discover failed media_type=%s genre=%s genre_id=%s page=%s reason=%s",
                                media_type,
                                genre_name,
                                genre_id,
                                page,
                                exc,
                            )
                            break
                        if not results:
                            break

                        new_results = 0
                        for item in results:
                            if add_candidate(item, source, source_lanes):
                                genre_added += 1
                                added_for_seed += 1
                                new_results += 1
                            if len(candidates) >= max_candidates or genre_added >= max_genre or added_for_seed >= per_genre_limit:
                                break

                        if new_results == 0:
                            break
                        page += 1

                    if len(candidates) >= max_candidates or genre_added >= max_genre or added_for_seed >= per_genre_limit:
                        break

        page = 1
        trending_added = 0
        while len(candidates) < max_candidates:
            try:
                trending_results = await self.get_trending(page=page)
            except ExternalServiceError as exc:
                logger.warning("Seer trending fetch failed page=%s reason=%s", page, exc)
                break
            if not trending_results:
                break

            for item in trending_results:
                if add_candidate(item, "trending", ["trending_lane"]):
                    trending_added += 1
                if len(candidates) >= max_candidates:
                    return candidates
                if trending_added >= max_trending:
                    return candidates

            page += 1

        return candidates

    async def get_genre_discover(self, media_type: str, genre_id: int, *, page: int = 1) -> list[dict[str, Any]]:
        if media_type == "movie":
            path = "/api/v1/discover/movies"
        elif media_type == "tv":
            path = "/api/v1/discover/tv"
        else:
            return []

        payload = await self._request(
            "GET",
            path,
            params={"genre": genre_id, "page": page},
        )
        return self._extract_results(payload)

    async def get_genre_map(self, media_type: str) -> dict[int, str]:
        self._refresh_connection()
        if media_type in self._genre_cache:
            return self._genre_cache[media_type]

        payload = await self._request("GET", f"/api/v1/genres/{media_type}")
        items = payload if isinstance(payload, list) else []
        genre_map = {int(item["id"]): item["name"] for item in items if "id" in item and "name" in item}
        self._genre_cache[media_type] = genre_map
        return genre_map

    @staticmethod
    def _extract_results(payload: Any) -> list[dict[str, Any]]:
        if isinstance(payload, list):
            return [item for item in payload if isinstance(item, dict)]

        if isinstance(payload, dict):
            for key in ("results", "Items", "items"):
                value = payload.get(key)
                if isinstance(value, list):
                    return [item for item in value if isinstance(item, dict)]

        return []

    @staticmethod
    def _extract_tmdb_id(item: dict[str, Any]) -> int | None:
        provider_ids = item.get("ProviderIds", {})
        raw_tmdb = (
            provider_ids.get("Tmdb")
            or provider_ids.get("TMDB")
            or provider_ids.get("tmdb")
        )
        if raw_tmdb is None:
            return None

        try:
            return int(raw_tmdb)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _map_jellyfin_media_type(item_type: str | None) -> str | None:
        if item_type == "Movie":
            return "movie"
        if item_type in {"Series", "Episode"}:
            return "tv"
        return None

    @staticmethod
    def _resolve_genre_id(
        media_type: str,
        genre_name: str,
        *,
        movie_genres: dict[int, str],
        tv_genres: dict[int, str],
    ) -> int | None:
        genre_map = movie_genres if media_type == "movie" else tv_genres
        target = SeerClient._normalize_genre_lookup_value(genre_name)
        if not target:
            return None

        exact_matches: list[int] = []
        partial_matches: list[int] = []
        target_tokens = set(target.split())
        for genre_id, raw_name in genre_map.items():
            normalized = SeerClient._normalize_genre_lookup_value(raw_name)
            if normalized == target:
                exact_matches.append(int(genre_id))
                continue

            normalized_tokens = set(normalized.split())
            if target_tokens and target_tokens.issubset(normalized_tokens):
                partial_matches.append(int(genre_id))

        if exact_matches:
            return sorted(exact_matches)[0]
        if partial_matches:
            return sorted(partial_matches)[0]
        return None

    @staticmethod
    def _normalize_genre_lookup_value(value: Any) -> str:
        normalized = str(value or "").strip().lower()
        normalized = normalized.replace("&", " and ")
        normalized = normalized.replace("/", " ")
        normalized = normalized.replace("-", " ")
        normalized = " ".join(normalized.split())
        return normalized

    @staticmethod
    def _normalize_candidate(
        item: dict[str, Any],
        movie_genres: dict[int, str],
        tv_genres: dict[int, str],
        source: str,
        source_lanes: list[str],
    ) -> dict[str, Any] | None:
        media_type = item.get("mediaType")
        if media_type not in {"movie", "tv"}:
            return None

        media_id = item.get("id")
        if media_id is None:
            return None

        title = item.get("title") or item.get("name")
        if not title:
            return None

        genre_map = movie_genres if media_type == "movie" else tv_genres
        genre_names = [
            genre_map[genre_id]
            for genre_id in item.get("genreIds", [])
            if genre_id in genre_map
        ]

        return {
            "media_type": media_type,
            "media_id": int(media_id),
            "title": title,
            "overview": item.get("overview", ""),
            "genres": genre_names,
            "rating": item.get("voteAverage"),
            "vote_count": item.get("voteCount"),
            "popularity": item.get("popularity"),
            "release_date": item.get("releaseDate") or item.get("firstAirDate"),
            "poster_path": item.get("posterPath"),
            "backdrop_path": item.get("backdropPath"),
            "media_info": item.get("mediaInfo", {}),
            "external_ids": SeerClient._extract_candidate_external_ids(item),
            "sources": [source],
            "source_lanes": list(source_lanes),
        }

    @staticmethod
    def _extract_candidate_external_ids(item: dict[str, Any]) -> dict[str, str]:
        external_ids: dict[str, str] = {}

        media_id = item.get("id")
        try:
            if media_id is not None:
                external_ids["tmdb"] = str(int(media_id))
        except (TypeError, ValueError):
            pass

        for block in (
            item,
            item.get("mediaInfo"),
            item.get("media"),
            item.get("requestedMedia"),
        ):
            if not isinstance(block, dict):
                continue

            for key, provider_name in (
                ("tvdbId", "tvdb"),
                ("TvdbId", "tvdb"),
                ("imdbId", "imdb"),
                ("ImdbId", "imdb"),
                ("tmdbId", "tmdb"),
                ("TmdbId", "tmdb"),
            ):
                value = block.get(key)
                if value not in (None, ""):
                    external_ids.setdefault(provider_name, str(value).strip())

            provider_ids = block.get("externalIds")
            if isinstance(provider_ids, dict):
                for key, provider_name in (
                    ("tvdb", "tvdb"),
                    ("Tvdb", "tvdb"),
                    ("TVDB", "tvdb"),
                    ("imdb", "imdb"),
                    ("Imdb", "imdb"),
                    ("IMDB", "imdb"),
                    ("tmdb", "tmdb"),
                    ("Tmdb", "tmdb"),
                    ("TMDB", "tmdb"),
                ):
                    value = provider_ids.get(key)
                    if value not in (None, ""):
                        external_ids.setdefault(provider_name, str(value).strip())

        return external_ids

    @staticmethod
    def _decode_response_payload(response: httpx.Response) -> Any:
        if not response.content:
            return {}

        content_type = response.headers.get("content-type", "")
        if "application/json" in content_type:
            return response.json()

        return response.text

    @staticmethod
    def _coerce_request_id(payload: Any) -> int | None:
        if not isinstance(payload, dict):
            return None
        candidates: list[Any] = [
            payload.get("id"),
            payload.get("requestId"),
        ]

        request_block = payload.get("request")
        if isinstance(request_block, dict):
            candidates.extend([request_block.get("id"), request_block.get("requestId")])

        for block_key in ("media", "mediaInfo", "requestedMedia"):
            block = payload.get(block_key)
            if not isinstance(block, dict):
                continue
            nested_request = block.get("request")
            if isinstance(nested_request, dict):
                candidates.extend([nested_request.get("id"), nested_request.get("requestId")])
            nested_requests = block.get("requests")
            if isinstance(nested_requests, list):
                for nested in nested_requests:
                    if isinstance(nested, dict):
                        candidates.extend([nested.get("id"), nested.get("requestId")])

        for raw_id in candidates:
            if raw_id is None:
                continue
            try:
                return int(raw_id)
            except (TypeError, ValueError):
                continue
        return None

    @staticmethod
    def _request_result_message(payload: Any, response: httpx.Response) -> str:
        if isinstance(payload, dict):
            for key in ("message", "error", "detail"):
                value = payload.get(key)
                if value is not None and str(value).strip():
                    return str(value).strip()

        if isinstance(payload, str) and payload.strip():
            return payload.strip()

        return response.reason_phrase or "Unknown response"
