import re
from pathlib import Path


PLUGIN_ROOT = Path(__file__).resolve().parents[1] / "jellyfin-plugin"
SUGGESTION_SERVICE = PLUGIN_ROOT / "Vanguarr" / "Services" / "VanguarrSuggestionCatalogService.cs"


def _is_resolvable_method_body() -> str:
    source = SUGGESTION_SERVICE.read_text(encoding="utf-8")
    signature = "private static bool IsResolvableLibraryItem(BaseItem item)"
    start = source.index(signature)
    brace = source.index("{", start)
    depth = 0
    for index in range(brace, len(source)):
        if source[index] == "{":
            depth += 1
        elif source[index] == "}":
            depth -= 1
            if depth == 0:
                return source[start : index + 1]
    raise AssertionError("IsResolvableLibraryItem body was not terminated")


def test_suggestion_resolution_accepts_local_and_gelato_remote_items() -> None:
    body = _is_resolvable_method_body()

    assert set(re.findall(r"LocationType\.\w+", body)) == {
        "LocationType.FileSystem",
        "LocationType.Remote",
    }
    assert "item.LocationType != LocationType.FileSystem" in body
    assert "item.LocationType != LocationType.Remote" in body


def test_suggestion_resolution_keeps_existing_rejections_and_path_check() -> None:
    body = _is_resolvable_method_body()

    assert "item.ChannelId != Guid.Empty" in body
    assert "item.SourceType == SourceType.Channel" in body
    assert "item.IsVirtualItem" in body
    assert "!string.IsNullOrWhiteSpace(item.Path)" in body
    assert "item.PhysicalLocations.Any(path => !string.IsNullOrWhiteSpace(path))" in body


def test_plugin_requests_and_applies_a_limit_per_suggested_view() -> None:
    source = SUGGESTION_SERVICE.read_text(encoding="utf-8")

    assert "&per_type=true" in source
    assert "Take(Math.Max(1, config.SuggestionLimit) * 2)" in source
    assert ".Take(Math.Max(1, config.SuggestionLimit))" in source
