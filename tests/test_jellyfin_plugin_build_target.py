import xml.etree.ElementTree as ET
from pathlib import Path


PLUGIN_ROOT = Path(__file__).resolve().parents[1] / "jellyfin-plugin"
CSPROJ = PLUGIN_ROOT / "Vanguarr" / "Vanguarr.csproj"
PACKAGE_SCRIPT = PLUGIN_ROOT / "package.ps1"

# One build per supported Jellyfin line: 10.11 ships on .NET 9, 12.3 on .NET 10.
EXPECTED_TARGETS = {
    "net9.0": {
        "Jellyfin.Controller": "10.11.3",
        "Jellyfin.Model": "10.11.3",
    },
    "net10.0": {
        "Jellyfin.Controller": "12.3.0",
        "Jellyfin.Model": "12.3.0",
    },
}
EXPECTED_ABIS = ["10.11.0.0", "12.3.0.0"]


def _project() -> ET.Element:
    return ET.parse(CSPROJ).getroot()


def _groups_for(groups: list[ET.Element], framework: str) -> list[ET.Element]:
    return [group for group in groups if framework in (group.attrib.get("Condition") or "")]


def test_jellyfin_plugin_builds_one_target_per_jellyfin_version() -> None:
    root = _project()

    target_frameworks = [element.text.strip() for element in root.iter("TargetFrameworks") if element.text]

    assert target_frameworks == ["net9.0;net10.0"]
    assert list(root.iter("TargetFramework")) == []


def test_each_plugin_target_references_its_own_jellyfin_packages() -> None:
    root = _project()
    item_groups = root.findall("ItemGroup")

    for framework, expected_packages in EXPECTED_TARGETS.items():
        versions: dict[str, str] = {}
        for group in _groups_for(item_groups, framework):
            for reference in group.findall("PackageReference"):
                versions[reference.attrib["Include"]] = reference.attrib.get("Version", "")
        assert versions == expected_packages, framework


def test_plugin_versions_can_differ_per_target() -> None:
    root = _project()
    property_groups = root.findall("PropertyGroup")

    # No shared Version: each target owns its plugin version, so the two zips can carry
    # different numbers (the 12.3 build needs the higher one).
    assert not any(group.findtext("Version") for group in property_groups if not group.attrib.get("Condition"))

    for framework in EXPECTED_TARGETS:
        versions = [
            (group.findtext("Version"), group.findtext("AssemblyVersion"), group.findtext("FileVersion"))
            for group in _groups_for(property_groups, framework)
            if group.findtext("Version")
        ]
        assert len(versions) == 1, f"{framework} needs exactly one Version"
        version, assembly_version, file_version = versions[0]
        assert version is not None
        assert version == assembly_version == file_version
        assert len(version.split(".")) == 4


def test_package_script_builds_and_zips_each_target_with_its_jellyfin_version() -> None:
    script = PACKAGE_SCRIPT.read_text(encoding="utf-8")

    for framework in EXPECTED_TARGETS:
        assert framework in script, framework
    for abi in EXPECTED_ABIS:
        assert abi in script, abi
    assert "targetAbi" in script
    assert "Get-FileHash" in script
    assert "Compress-Archive" in script
