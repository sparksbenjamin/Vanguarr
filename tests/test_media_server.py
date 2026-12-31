import asyncio

from app.api.jellyfin import JellyfinClient, VANGUARR_JELLYFIN_PLUGIN_REPOSITORY_URL
from app.api.media_server import MediaServerClient
from app.api.plex import PlexClient
from app.core.services import VanguarrService
from app.core.settings import Settings


def test_media_server_client_switches_to_plex() -> None:
    settings = Settings(
        media_server_provider="plex",
        plex_base_url="http://plex:32400",
        plex_api_token="secret-token",
        plex_client_identifier="vanguarr-tests",
    )

    client = MediaServerClient(settings)

    assert client.provider_key == "plex"
    assert client.provider_label == "Plex"
    assert client.plex.base_url == "http://plex:32400"
    assert client.plex.headers["X-Plex-Token"] == "secret-token"
    assert client.plex.headers["X-Plex-Client-Identifier"] == "vanguarr-tests"


def test_plex_history_normalization_preserves_expected_shape() -> None:
    item = {
        "title": "My Episode",
        "type": "episode",
        "viewedAt": 1_713_156_000,
        "grandparentTitle": "My Show",
        "ratingKey": "1234",
    }
    metadata = {
        "type": "episode",
        "title": "My Episode",
        "grandparentTitle": "My Show",
        "Genre": [{"tag": "Drama"}, {"tag": "Mystery"}],
        "rating": 8.4,
        "year": 2024,
        "originallyAvailableAt": "2024-04-01",
        "Guid": [
            {"id": "tmdb://9876"},
            {"id": "imdb://tt1234567"},
        ],
    }

    normalized = PlexClient._normalize_history_item(item, metadata)

    assert normalized is not None
    assert normalized["Type"] == "Episode"
    assert normalized["Name"] == "My Episode"
    assert normalized["SeriesName"] == "My Show"
    assert normalized["Genres"] == ["Drama", "Mystery"]
    assert normalized["CommunityRating"] == 8.4
    assert normalized["ProductionYear"] == 2024
    assert normalized["PremiereDate"] == "2024-04-01"
    assert normalized["ProviderIds"]["Tmdb"] == "9876"
    assert normalized["ProviderIds"]["Imdb"] == "tt1234567"
    assert normalized["UserData"]["LastPlayedDate"].endswith("Z")


def test_jellyfin_repository_upsert_adds_missing_repo() -> None:
    repositories, added, enabled, changed = JellyfinClient._upsert_repository(
        [],
        name="Vanguarr",
        url=VANGUARR_JELLYFIN_PLUGIN_REPOSITORY_URL,
    )

    assert added is True
    assert enabled is False
    assert changed is True
    assert repositories == [
        {
            "Name": "Vanguarr",
            "Url": VANGUARR_JELLYFIN_PLUGIN_REPOSITORY_URL,
            "Enabled": True,
        }
    ]


def test_jellyfin_repository_upsert_enables_existing_repo() -> None:
    repositories, added, enabled, changed = JellyfinClient._upsert_repository(
        [
            {
                "Name": "Vanguarr",
                "Url": VANGUARR_JELLYFIN_PLUGIN_REPOSITORY_URL,
                "Enabled": False,
            }
        ],
        name="Vanguarr",
        url=VANGUARR_JELLYFIN_PLUGIN_REPOSITORY_URL,
    )

    assert added is False
    assert enabled is True
    assert changed is True
    assert repositories[0]["Enabled"] is True


def test_jellyfin_playback_history_fetches_all_pages_when_full_history_enabled() -> None:
    settings = Settings(
        jellyfin_base_url="http://jellyfin:8096",
        jellyfin_api_key="secret-token",
        profile_history_limit=2,
        profile_use_full_history=True,
    )
    client = JellyfinClient(settings)
    calls: list[dict[str, object]] = []

    async def fake_request(method: str, path: str, params=None, **kwargs):
        calls.append(dict(params or {}))
        start_index = int((params or {}).get("startIndex") or 0)
        if start_index == 0:
            return {"Items": [{"Id": "one"}, {"Id": "two"}], "TotalRecordCount": 3}
        return {"Items": [{"Id": "three"}], "TotalRecordCount": 3}

    client._request = fake_request  # type: ignore[method-assign]

    history = asyncio.run(client.get_playback_history("user-1"))

    assert [item["Id"] for item in history] == ["one", "two", "three"]
    assert len(calls) == 2
    assert calls[0]["startIndex"] == 0
    assert calls[1]["startIndex"] == 2


def test_jellyfin_items_queries_disable_box_set_collapse_and_normalizer_drops_box_sets() -> None:
    settings = Settings(
        jellyfin_base_url="http://jellyfin:8096",
        jellyfin_api_key="secret-token",
        profile_use_full_history=True,
    )
    client = JellyfinClient(settings)
    calls: list[tuple[str, dict[str, object]]] = []

    # Shaped like the live library that returned 186 BoxSet rows and 5 Movie rows.
    box_set_row = {
        "Id": "boxset-1",
        "Name": "Alien Collection",
        "SortName": "Alien Collection",
        "Type": "BoxSet",
        "ProviderIds": {"Tmdb": "8091"},
    }
    movie_rows = [
        {
            "Id": "movie-1",
            "Name": "Alien",
            "SortName": "Alien",
            "Type": "Movie",
            "Overview": "Crew answers a distress call.",
            "Genres": ["Horror", "Sci-Fi"],
            "CommunityRating": 8.4,
            "ProviderIds": {"Tmdb": "348"},
            "PremiereDate": "1979-05-25T00:00:00.0000000Z",
            "ProductionYear": 1979,
        },
        {
            "Id": "movie-2",
            "Name": "Aliens",
            "SortName": "Aliens",
            "Type": "Movie",
            "Overview": "Return to LV-426.",
            "Genres": ["Action", "Sci-Fi"],
            "CommunityRating": 8.4,
            "ProviderIds": {"Tmdb": "679"},
            "PremiereDate": "1986-07-18T00:00:00.0000000Z",
            "ProductionYear": 1986,
        },
    ]
    items_payload = {"Items": [box_set_row, *movie_rows], "TotalRecordCount": 3}

    async def fake_request(method: str, path: str, params=None, **kwargs):
        params = dict(params or {})
        calls.append((path, params))
        if params.get("ids"):
            wanted = str(params["ids"])
            return {
                "Items": [row for row in [box_set_row, *movie_rows] if row.get("Id") == wanted]
            }
        return items_payload

    client._request = fake_request  # type: ignore[method-assign]

    library_items = asyncio.run(client.get_library_items())
    history_items = asyncio.run(client.get_playback_history("user-1"))
    resumable_items = asyncio.run(client.get_resumable_items("user-1"))
    favorite_items = asyncio.run(client.get_favorite_items("user-1"))

    for items in (library_items, history_items, resumable_items, favorite_items):
        assert [item["Id"] for item in items] == ["boxset-1", "movie-1", "movie-2"]
    metadata_calls = [params for _path, params in calls if params.get("ids")]
    assert [params["ids"] for params in metadata_calls] == ["movie-1", "movie-2"]
    direct_calls = [(path, params) for path, params in calls if not params.get("ids")]
    assert len(direct_calls) == 4
    for path, params in direct_calls:
        assert path == "/Items"
        assert params["collapseBoxSetItems"] == "false"
        assert "Movie" in str(params["includeItemTypes"])

    sync_payloads = [
        VanguarrService._library_item_to_sync_payload(item) for item in library_items
    ]
    assert sync_payloads[0] is None
    assert [payload["title"] for payload in sync_payloads[1:] if payload is not None] == [
        "Alien",
        "Aliens",
    ]
    assert [payload["media_type"] for payload in sync_payloads[1:] if payload is not None] == [
        "movie",
        "movie",
    ]


def test_plex_history_items_fetch_all_pages_when_full_history_enabled() -> None:
    settings = Settings(
        media_server_provider="plex",
        plex_base_url="http://plex:32400",
        plex_api_token="secret-token",
        profile_history_limit=2,
        profile_use_full_history=True,
    )
    client = PlexClient(settings)
    calls: list[dict[str, object]] = []

    async def fake_request(method: str, path: str, params=None, **kwargs):
        calls.append(dict(params or {}))
        start = int((params or {}).get("X-Plex-Container-Start") or 0)
        if start == 0:
            return {"MediaContainer": {"Metadata": [{"ratingKey": "1"}, {"ratingKey": "2"}], "totalSize": 3}}
        return {"MediaContainer": {"Metadata": [{"ratingKey": "3"}], "totalSize": 3}}

    client._request = fake_request  # type: ignore[method-assign]

    history = asyncio.run(client._get_history_items(account_id="user-1", limit=None))

    assert [item["ratingKey"] for item in history] == ["1", "2", "3"]
    assert len(calls) == 2
    assert calls[0]["X-Plex-Container-Start"] == 0
    assert calls[1]["X-Plex-Container-Start"] == 2


def test_plex_metadata_fetch_bounds_concurrency_and_records_failures(caplog) -> None:
    settings = Settings(
        media_server_provider="plex",
        plex_base_url="http://plex:32400",
        plex_api_token="secret-token",
        plex_client_identifier="vanguarr-tests",
    )
    client = PlexClient(settings)
    state = {"active": 0, "peak": 0}
    failed_key = "25"

    async def fake_get_metadata_item(rating_key: str) -> dict[str, object]:
        state["active"] += 1
        state["peak"] = max(state["peak"], state["active"])
        try:
            await asyncio.sleep(0.02)
            if rating_key == failed_key:
                raise RuntimeError("metadata unavailable")
            return {"ratingKey": rating_key, "title": f"Item {rating_key}"}
        finally:
            state["active"] -= 1

    client._get_metadata_item = fake_get_metadata_item  # type: ignore[method-assign]
    keys = {str(index) for index in range(50)}

    metadata_map = asyncio.run(client._fetch_metadata_map(keys))

    assert asyncio.run(client._fetch_metadata_map(set())) == {}
    assert state["peak"] == client.metadata_fetch_concurrency
    assert state["peak"] <= 6
    assert list(metadata_map) == sorted(keys)
    assert metadata_map[failed_key] == {}
    assert metadata_map["0"] == {"ratingKey": "0", "title": "Item 0"}
    assert metadata_map["49"] == {"ratingKey": "49", "title": "Item 49"}
    assert f"Plex metadata enrichment skipped rating_key={failed_key}" in caplog.text
    assert "metadata unavailable" in caplog.text
