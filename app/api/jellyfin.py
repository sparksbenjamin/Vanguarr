from __future__ import annotations

from typing import Any
from urllib.parse import quote

import httpx

from app.api.base import BaseAPIClient, ClientConfigError, ConnectionCheck, ExternalServiceError
from app.api.history_limit import trim_history_to_title_limit
from app.core.settings import Settings


VANGUARR_JELLYFIN_PLUGIN_NAME = "Vanguarr"
VANGUARR_JELLYFIN_PLUGIN_GUID = "7d7e8c4f-0fbe-48d0-95a9-8ca4c7d7c5e8"
VANGUARR_JELLYFIN_PLUGIN_REPOSITORY_NAME = "Vanguarr"
VANGUARR_JELLYFIN_PLUGIN_REPOSITORY_URL = (
    "https://raw.githubusercontent.com/sparksbenjamin/Vanguarr/main/jellyfin-plugin/manifest.json"
)


class JellyfinClient(BaseAPIClient):
    service_name = "Jellyfin"
    provider_key = "jellyfin"
    provider_label = "Jellyfin"
    library_sync_timeout_seconds = 60.0
    history_timeout_seconds = 60.0
    history_page_size = 200
    history_retry_page_size = 50
    history_page_fields = "UserData,SeriesName,SeriesId"
    history_metadata_fields = "Overview,Genres,CommunityRating,ProviderIds,ProductionYear,PremiereDate"

    def __init__(self, settings: Settings) -> None:
        super().__init__(None)
        self.settings = settings
        self._history_metadata_cache: dict[str, dict[str, Any]] = {}
        self._refresh_connection()

    def _current_settings(self) -> Settings:
        if hasattr(self.settings, "snapshot"):
            return self.settings.snapshot()
        return self.settings

    def _refresh_connection(self) -> Settings:
        settings = self._current_settings()
        self._set_connection(
            settings.jellyfin_base_url,
            headers=self._build_headers(settings.jellyfin_api_key),
        )
        return settings

    @staticmethod
    def _build_headers(api_key: str | None) -> dict[str, str]:
        headers = {}
        if api_key:
            headers["Authorization"] = f'MediaBrowser Token="{api_key}"'
            headers["X-Emby-Token"] = api_key
        return headers

    async def test_connection(self) -> ConnectionCheck:
        settings = self._refresh_connection()
        if not self.base_url:
            return ConnectionCheck(
                service="Jellyfin",
                ok=False,
                detail="JELLYFIN_BASE_URL is not configured.",
            )

        public_info = await self._request("GET", "/System/Info/Public")
        server_name = public_info.get("ServerName", "Jellyfin")
        version = public_info.get("Version", "unknown")

        if not settings.jellyfin_api_key:
            return ConnectionCheck(
                service="Jellyfin",
                ok=False,
                detail="Server is reachable, but JELLYFIN_API_KEY is missing.",
                meta={"server_name": server_name, "version": version},
            )

        users = await self._request("GET", "/Users")
        return ConnectionCheck(
            service="Jellyfin",
            ok=True,
            detail=f"Connected to {server_name} {version}.",
            meta={
                "provider": self.provider_key,
                "provider_name": self.provider_label,
                "server_name": server_name,
                "version": version,
                "users": len(users),
            },
        )

    async def list_users(self) -> list[dict[str, Any]]:
        settings = self._refresh_connection()
        if not settings.jellyfin_api_key:
            raise ClientConfigError("JELLYFIN_API_KEY is required to query users.")

        payload = await self._request("GET", "/Users")
        users = payload if isinstance(payload, list) else payload.get("Items", [])
        return [
            user
            for user in users
            if not user.get("Policy", {}).get("IsDisabled", False)
        ]

    @staticmethod
    def _is_timeout_error(exc: Exception) -> bool:
        if isinstance(exc.__cause__, httpx.TimeoutException):
            return True
        message = str(exc).lower()
        return "timeout" in message or "timed out" in message

    async def _request_history_page(self, params: dict[str, Any]) -> dict[str, Any]:
        payload = await self._request(
            "GET",
            "/Items",
            params=params,
            timeout=self.history_timeout_seconds,
        )
        return payload if isinstance(payload, dict) else {}

    async def _fetch_history_title_metadata(self, item_id: str) -> dict[str, Any]:
        cached = self._history_metadata_cache.get(item_id)
        if cached is not None:
            return cached
        params = {
            "ids": item_id,
            "fields": self.history_metadata_fields,
        }
        try:
            payload = await self._request(
                "GET",
                "/Items",
                params=params,
                timeout=self.history_timeout_seconds,
            )
        except ExternalServiceError as exc:
            if not self._is_timeout_error(exc):
                raise
            payload = await self._request(
                "GET",
                "/Items",
                params=params,
                timeout=self.history_timeout_seconds,
            )
        items = payload.get("Items", []) if isinstance(payload, dict) else []
        metadata = items[0] if items and isinstance(items[0], dict) else {}
        self._history_metadata_cache[item_id] = metadata
        return metadata

    async def _enrich_history_metadata(self, items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        metadata_ids: list[str] = []
        seen_ids: set[str] = set()
        for item in items:
            if item.get("Type") == "Episode":
                metadata_id = str(item.get("SeriesId") or "").strip()
            elif item.get("Type") == "Movie":
                metadata_id = str(item.get("Id") or "").strip()
            else:
                metadata_id = ""
            if metadata_id and metadata_id not in seen_ids:
                seen_ids.add(metadata_id)
                metadata_ids.append(metadata_id)

        for metadata_id in metadata_ids:
            if metadata_id not in self._history_metadata_cache:
                await self._fetch_history_title_metadata(metadata_id)

        enriched: list[dict[str, Any]] = []
        for item in items:
            if item.get("Type") == "Episode":
                metadata_id = str(item.get("SeriesId") or "").strip()
            elif item.get("Type") == "Movie":
                metadata_id = str(item.get("Id") or "").strip()
            else:
                metadata_id = ""
            metadata = self._history_metadata_cache.get(metadata_id, {}) if metadata_id else {}
            if not metadata:
                enriched.append(item)
                continue
            clone = dict(item)
            for key in (
                "Overview",
                "Genres",
                "CommunityRating",
                "ProviderIds",
                "ProductionYear",
                "PremiereDate",
            ):
                if key in metadata and metadata.get(key) not in (None, ""):
                    clone[key] = metadata[key]
            if item.get("Type") == "Episode" and not clone.get("SeriesName") and metadata.get("Name"):
                clone["SeriesName"] = metadata["Name"]
            enriched.append(clone)
        return enriched

    async def get_playback_history(self, user_id: str, limit: int | None = None) -> list[dict[str, Any]]:
        settings = self._refresh_connection()
        if not settings.jellyfin_api_key:
            raise ClientConfigError("JELLYFIN_API_KEY is required to query playback history.")

        target_limit = limit
        title_limit: int | None = None
        if target_limit is None and not settings.profile_use_full_history:
            title_limit = max(1, int(settings.profile_history_limit))
        elif target_limit is not None:
            title_limit = max(1, int(target_limit))
        target_limit = None

        page_size = min(target_limit or self.history_page_size, self.history_page_size)
        start_index = 0
        items: list[dict[str, Any]] = []
        total_record_count = 0

        while True:
            params: dict[str, Any] = {
                "userId": user_id,
                "limit": page_size,
                "startIndex": start_index,
                "recursive": "true",
                "includeItemTypes": "Movie,Series,Episode",
                "collapseBoxSetItems": "false",
                "filters": "IsPlayed",
                "sortBy": "DatePlayed",
                "sortOrder": "Descending",
                "fields": self.history_page_fields,
            }
            try:
                payload = await self._request_history_page(params)
            except ExternalServiceError as exc:
                if not self._is_timeout_error(exc):
                    raise
                retry_size = min(self.history_retry_page_size, max(1, page_size // 2))
                if retry_size >= page_size:
                    retry_size = max(1, page_size - 1)
                page_size = retry_size
                params["limit"] = page_size
                payload = await self._request_history_page(params)

            batch = payload.get("Items", []) if isinstance(payload, dict) else []
            items.extend(batch)
            total_record_count = int(payload.get("TotalRecordCount") or 0) if isinstance(payload, dict) else 0
            if not batch:
                if total_record_count and len(items) < total_record_count:
                    if target_limit is None or len(items) < target_limit:
                        raise ExternalServiceError(
                            "Jellyfin playback history ended before TotalRecordCount "
                            f"({len(items)} of {total_record_count})."
                        )
                break
            if target_limit is not None and len(items) >= target_limit:
                break

            start_index += len(batch)
            if total_record_count:
                if len(items) >= total_record_count:
                    break
                continue
            if len(batch) < page_size:
                break

        if title_limit is not None:
            result_items = trim_history_to_title_limit(items, title_limit)
        elif target_limit is not None:
            result_items = items[:target_limit]
        else:
            result_items = items
        return await self._enrich_history_metadata(result_items)

    async def get_resumable_items(self, user_id: str, limit: int = 150) -> list[dict[str, Any]]:
        settings = self._refresh_connection()
        if not settings.jellyfin_api_key:
            raise ClientConfigError("JELLYFIN_API_KEY is required to query resumable items.")

        payload = await self._request(
            "GET",
            "/Items",
            params={
                "userId": user_id,
                "limit": max(1, int(limit)),
                "recursive": "true",
                "includeItemTypes": "Movie,Episode",
                "collapseBoxSetItems": "false",
                "filters": "IsResumable",
                "sortBy": "DatePlayed",
                "sortOrder": "Descending",
                "fields": (
                    "Overview,Genres,CommunityRating,ProviderIds,ProductionYear,"
                    "PremiereDate,SeriesName,UserData"
                ),
            },
        )
        return payload.get("Items", []) if isinstance(payload, dict) else []

    async def get_favorite_items(self, user_id: str, limit: int | None = None) -> list[dict[str, Any]]:
        settings = self._refresh_connection()
        if not settings.jellyfin_api_key:
            raise ClientConfigError("JELLYFIN_API_KEY is required to query favorite items.")

        page_size = min(limit or 150, 150)
        items: list[dict[str, Any]] = []
        start_index = 0

        while True:
            payload = await self._request(
                "GET",
                "/Items",
                params={
                    "userId": user_id,
                    "limit": page_size,
                    "startIndex": start_index,
                    "recursive": "true",
                    "includeItemTypes": "Movie,Series",
                    "collapseBoxSetItems": "false",
                    "filters": "IsFavorite",
                    "sortBy": "SortName",
                    "sortOrder": "Ascending",
                    "fields": (
                        "Overview,Genres,CommunityRating,ProviderIds,ProductionYear,"
                        "PremiereDate,SeriesName,SeriesId,Taglines,UserData,Path"
                    ),
                },
            )
            batch = payload.get("Items", []) if isinstance(payload, dict) else []
            items.extend(batch)

            total_record_count = int(payload.get("TotalRecordCount") or 0) if isinstance(payload, dict) else 0
            if not batch:
                break
            if limit is not None and len(items) >= limit:
                break

            start_index += len(batch)
            if total_record_count:
                if len(items) >= total_record_count:
                    break
                continue
            if len(batch) < page_size:
                break

        if limit is not None:
            return items[:limit]
        return items

    async def get_library_items(
        self,
        *,
        user_id: str | None = None,
        limit: int | None = None,
        search_term: str | None = None,
        media_type: str | None = None,
        parent_id: str | None = None,
    ) -> list[dict[str, Any]]:
        settings = self._refresh_connection()
        if not settings.jellyfin_api_key:
            raise ClientConfigError("JELLYFIN_API_KEY is required to query library items.")

        include_item_types = "Movie,Series"
        if media_type == "movie":
            include_item_types = "Movie"
        elif media_type == "tv":
            include_item_types = "Series"

        page_size = min(limit or 150, 150)
        items: list[dict[str, Any]] = []
        start_index = 0

        while True:
            params: dict[str, Any] = {
                "limit": page_size,
                "startIndex": start_index,
                "recursive": "true",
                "includeItemTypes": include_item_types,
                "collapseBoxSetItems": "false",
                "sortBy": "SortName",
                "sortOrder": "Ascending",
                "fields": (
                    "Overview,Genres,CommunityRating,ProviderIds,ProductionYear,PremiereDate,DateCreated,Path,OfficialRating"
                ),
            }
            if user_id:
                params["userId"] = user_id
            if search_term:
                params["searchTerm"] = search_term
            if parent_id:
                params["parentId"] = parent_id

            payload = await self._request(
                "GET",
                "/Items",
                params=params,
                timeout=self.library_sync_timeout_seconds,
            )
            batch = payload.get("Items", []) if isinstance(payload, dict) else []
            items.extend(batch)

            total_record_count = int(payload.get("TotalRecordCount") or 0) if isinstance(payload, dict) else 0
            if not batch:
                break
            if limit is not None and len(items) >= limit:
                break
            if len(batch) < page_size:
                break
            if total_record_count and len(items) >= total_record_count:
                break

            start_index += len(batch)

        if limit is not None:
            return items[:limit]
        return items

    async def get_library_folders(self) -> list[dict[str, Any]]:
        settings = self._refresh_connection()
        if not settings.jellyfin_api_key:
            raise ClientConfigError("JELLYFIN_API_KEY is required to query Jellyfin libraries.")

        payload = await self._request(
            "GET",
            "/Library/VirtualFolders",
            timeout=self.library_sync_timeout_seconds,
        )
        folders = payload if isinstance(payload, list) else payload.get("Items", [])
        return [item for item in folders if isinstance(item, dict)]

    async def get_repositories(self) -> list[dict[str, Any]]:
        settings = self._refresh_connection()
        if not settings.jellyfin_api_key:
            raise ClientConfigError("JELLYFIN_API_KEY is required to manage Jellyfin plugin repositories.")

        payload = await self._request("GET", "/Repositories")
        return payload if isinstance(payload, list) else []

    async def set_repositories(self, repositories: list[dict[str, Any]]) -> None:
        settings = self._refresh_connection()
        if not settings.jellyfin_api_key:
            raise ClientConfigError("JELLYFIN_API_KEY is required to manage Jellyfin plugin repositories.")

        await self._request("POST", "/Repositories", json_body=repositories)

    async def get_plugins(self) -> list[dict[str, Any]]:
        settings = self._refresh_connection()
        if not settings.jellyfin_api_key:
            raise ClientConfigError("JELLYFIN_API_KEY is required to query installed Jellyfin plugins.")

        payload = await self._request("GET", "/Plugins")
        return payload if isinstance(payload, list) else []

    async def install_package(
        self,
        name: str,
        *,
        assembly_guid: str | None = None,
        version: str | None = None,
        repository_url: str | None = None,
    ) -> None:
        settings = self._refresh_connection()
        if not settings.jellyfin_api_key:
            raise ClientConfigError("JELLYFIN_API_KEY is required to install Jellyfin plugins.")

        params: dict[str, Any] = {}
        if assembly_guid:
            params["assemblyGuid"] = assembly_guid
        if version:
            params["version"] = version
        if repository_url:
            params["repositoryUrl"] = repository_url

        await self._request(
            "POST",
            f"/Packages/Installed/{quote(name, safe='')}",
            params=params or None,
        )

    @staticmethod
    def _normalize_repository(repository: dict[str, Any]) -> dict[str, Any]:
        return {
            "Name": str(repository.get("Name") or repository.get("name") or "").strip(),
            "Url": str(repository.get("Url") or repository.get("url") or "").strip(),
            "Enabled": bool(
                repository["Enabled"] if "Enabled" in repository else repository.get("enabled", False)
            ),
        }

    @staticmethod
    def _upsert_repository(
        repositories: list[dict[str, Any]],
        *,
        name: str,
        url: str,
    ) -> tuple[list[dict[str, Any]], bool, bool, bool]:
        normalized_url = url.strip().rstrip("/")
        updated: list[dict[str, Any]] = []
        found = False
        changed = False
        added = False
        enabled = False

        for repository in repositories:
            normalized = JellyfinClient._normalize_repository(repository)
            repository_url = normalized["Url"].rstrip("/")
            if repository_url.lower() == normalized_url.lower():
                found = True
                if not normalized["Enabled"]:
                    normalized["Enabled"] = True
                    enabled = True
                    changed = True
                if not normalized["Name"]:
                    normalized["Name"] = name
                    changed = True
            updated.append(normalized)

        if not found:
            updated.append(
                {
                    "Name": name,
                    "Url": url.strip(),
                    "Enabled": True,
                }
            )
            added = True
            changed = True

        return updated, added, enabled, changed

    async def install_vanguarr_plugin(self) -> dict[str, Any]:
        repositories = await self.get_repositories()
        updated_repositories, repository_added, repository_enabled, repositories_changed = self._upsert_repository(
            repositories,
            name=VANGUARR_JELLYFIN_PLUGIN_REPOSITORY_NAME,
            url=VANGUARR_JELLYFIN_PLUGIN_REPOSITORY_URL,
        )

        if repositories_changed:
            await self.set_repositories(updated_repositories)

        plugins = await self.get_plugins()
        plugin_already_installed = any(
            str(plugin.get("Id") or plugin.get("id") or "").strip().lower()
            == VANGUARR_JELLYFIN_PLUGIN_GUID.lower()
            for plugin in plugins
            if isinstance(plugin, dict)
        )

        plugin_install_requested = False
        if not plugin_already_installed:
            await self.install_package(
                VANGUARR_JELLYFIN_PLUGIN_NAME,
                assembly_guid=VANGUARR_JELLYFIN_PLUGIN_GUID,
                repository_url=VANGUARR_JELLYFIN_PLUGIN_REPOSITORY_URL,
            )
            plugin_install_requested = True

        details: list[str] = []
        if repository_added:
            details.append("Added the Vanguarr plugin repository to Jellyfin.")
        elif repository_enabled:
            details.append("Enabled the existing Vanguarr plugin repository in Jellyfin.")
        else:
            details.append("Vanguarr plugin repository was already configured in Jellyfin.")

        if plugin_already_installed:
            details.append("The Vanguarr Jellyfin plugin is already installed.")
        else:
            details.append("Requested Vanguarr plugin installation from the configured Jellyfin repository.")
            details.append("Restart Jellyfin after the install finishes so the plugin can load.")

        return {
            "plugin_name": VANGUARR_JELLYFIN_PLUGIN_NAME,
            "plugin_guid": VANGUARR_JELLYFIN_PLUGIN_GUID,
            "repository_name": VANGUARR_JELLYFIN_PLUGIN_REPOSITORY_NAME,
            "repository_url": VANGUARR_JELLYFIN_PLUGIN_REPOSITORY_URL,
            "repository_added": repository_added,
            "repository_enabled": repository_enabled,
            "plugin_already_installed": plugin_already_installed,
            "plugin_install_requested": plugin_install_requested,
            "restart_required": plugin_install_requested,
            "detail": " ".join(details),
        }

    async def playback_reporting_query(self, query: str) -> dict[str, Any]:
        """Run one read-only query through the Playback Reporting plugin's admin HTTP API."""
        settings = self._refresh_connection()
        if not settings.jellyfin_api_key:
            raise ClientConfigError("JELLYFIN_API_KEY is required to query the Playback Reporting plugin.")
        payload = await self._request(
            "POST",
            "/user_usage_stats/submit_custom_query",
            json_body={"CustomQueryString": str(query), "ReplaceUserId": False},
            timeout=30.0,
        )
        if not isinstance(payload, dict):
            raise ExternalServiceError("The Playback Reporting plugin returned an unexpected response.")
        return payload

    async def get_active_sessions(self) -> list[dict[str, Any]]:
        """Return the sessions Jellyfin reports right now (ids, user, device, NowPlayingItem)."""
        settings = self._refresh_connection()
        if not settings.jellyfin_api_key:
            raise ClientConfigError("JELLYFIN_API_KEY is required to read active sessions.")
        payload = await self._request("GET", "/Sessions", timeout=30.0)
        if isinstance(payload, list):
            return [entry for entry in payload if isinstance(entry, dict)]
        return []

    async def get_items_by_ids(self, item_ids: list[str]) -> list[dict[str, Any]]:
        """Return item details (runtime, series) for up to 50 Jellyfin item ids."""
        settings = self._refresh_connection()
        if not settings.jellyfin_api_key:
            raise ClientConfigError("JELLYFIN_API_KEY is required to read item details.")
        ids = [str(item_id).strip() for item_id in item_ids if str(item_id or "").strip()]
        if not ids:
            return []
        payload = await self._request("GET", "/Items", params={"ids": ",".join(ids[:50])})
        items = payload.get("Items") if isinstance(payload, dict) else payload
        if not isinstance(items, list):
            return []
        return [item for item in items if isinstance(item, dict)]

    async def get_played_history_full(self, user_id: str) -> list[dict[str, Any]]:
        """Every played Movie/Episode row for one user, without enrichment (V-041 merged record).

        Same V-038 paging hardening as get_playback_history (smaller retry page on timeout, never
        return a partial list as complete) but with no history limit and no metadata enrichment.
        Jellyfin Series-level rows are not requested: episodes carry the plays.
        """
        settings = self._refresh_connection()
        if not settings.jellyfin_api_key:
            raise ClientConfigError("JELLYFIN_API_KEY is required to query playback history.")

        page_size = self.history_page_size
        start_index = 0
        items: list[dict[str, Any]] = []
        total_record_count = 0

        while True:
            params: dict[str, Any] = {
                "userId": user_id,
                "limit": page_size,
                "startIndex": start_index,
                "recursive": "true",
                "includeItemTypes": "Movie,Episode",
                "collapseBoxSetItems": "false",
                "filters": "IsPlayed",
                "sortBy": "DatePlayed",
                "sortOrder": "Descending",
                "fields": "UserData,SeriesName,SeriesId",
            }
            try:
                payload = await self._request_history_page(params)
            except ExternalServiceError as exc:
                if not self._is_timeout_error(exc):
                    raise
                retry_size = min(self.history_retry_page_size, max(1, page_size // 2))
                if retry_size >= page_size:
                    retry_size = max(1, page_size - 1)
                page_size = retry_size
                params["limit"] = page_size
                payload = await self._request_history_page(params)

            batch = payload.get("Items", []) if isinstance(payload, dict) else []
            items.extend(batch)
            total_record_count = int(payload.get("TotalRecordCount") or 0) if isinstance(payload, dict) else 0
            if not batch:
                if total_record_count and len(items) < total_record_count:
                    raise ExternalServiceError(
                        "Jellyfin playback history ended before TotalRecordCount "
                        f"({len(items)} of {total_record_count})."
                    )
                break
            start_index += len(batch)
            if total_record_count:
                if len(items) >= total_record_count:
                    break
                continue
            if len(batch) < page_size:
                break
        return items

    async def get_user_policy(self, user_id: str) -> dict[str, Any] | None:
        """The Jellyfin user policy for one account (MaxParentalRating and friends)."""
        settings = self._refresh_connection()
        if not settings.jellyfin_api_key:
            raise ClientConfigError("JELLYFIN_API_KEY is required to read a user policy.")
        payload = await self._request("GET", f"/Users/{user_id}")
        policy = payload.get("Policy") if isinstance(payload, dict) else None
        return policy if isinstance(policy, dict) else None

    async def get_server_country_code(self) -> str:
        """Server country from Jellyfin's server configuration UICulture (e.g. en-US -> US)."""
        settings = self._refresh_connection()
        if not settings.jellyfin_api_key:
            raise ClientConfigError("JELLYFIN_API_KEY is required to read server configuration.")
        payload = await self._request("GET", "/System/Configuration")
        culture = str(payload.get("UICulture") or "") if isinstance(payload, dict) else ""
        parts = [part for part in culture.replace("_", "-").split("-") if part]
        if len(parts) >= 2:
            return parts[-1].strip().upper()
        return ""

    async def get_user_library_item_ids(self, user_id: str) -> list[str]:
        """Item ids of the Movies and Series this Jellyfin user may see (their policy applies)."""
        settings = self._refresh_connection()
        if not settings.jellyfin_api_key:
            raise ClientConfigError("JELLYFIN_API_KEY is required to read a user's library access.")

        item_ids: list[str] = []
        start_index = 0
        page_size = 500
        while True:
            payload = await self._request(
                "GET",
                "/Items",
                params={
                    "userId": user_id,
                    "limit": page_size,
                    "startIndex": start_index,
                    "recursive": "true",
                    "includeItemTypes": "Movie,Series",
                    "collapseBoxSetItems": "false",
                    # Access is mapped by item id: skip images and per-user watch data.
                    "enableImages": "false",
                    "enableUserData": "false",
                },
                timeout=30.0,
            )
            batch = payload.get("Items", []) if isinstance(payload, dict) else []
            if not isinstance(batch, list) or not batch:
                break
            for item in batch:
                if isinstance(item, dict) and item.get("Id"):
                    item_ids.append(str(item["Id"]).strip())
            total = int(payload.get("TotalRecordCount") or 0) if isinstance(payload, dict) else 0
            start_index += len(batch)
            if (total and start_index >= total) or len(batch) < page_size:
                break
        return item_ids
