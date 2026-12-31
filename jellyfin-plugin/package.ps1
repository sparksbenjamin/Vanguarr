param(
    [string]$Configuration = "Release"
)

$ErrorActionPreference = "Stop"

$root = Split-Path -Parent $MyInvocation.MyCommand.Path
$projectPath = Join-Path $root "Vanguarr\Vanguarr.csproj"
$projectXml = [xml](Get-Content $projectPath)
$stageRoot = Join-Path $root ".stage"
$distDir = Join-Path $root "dist"

# One plugin build per supported Jellyfin line. TargetAbi is the Jellyfin ABI that build loads on.
$targets = @(
    @{ Framework = "net9.0"; JellyfinVersion = "10.11"; TargetAbi = "10.11.0.0" },
    @{ Framework = "net10.0"; JellyfinVersion = "12.3"; TargetAbi = "12.3.0.0" }
)

function Get-TargetVersion {
    param(
        [xml]$Project,
        [string]$Framework
    )

    $group = $Project.Project.PropertyGroup |
        Where-Object { $_.Condition -like "*$Framework*" -and $_.Version } |
        Select-Object -First 1
    if ($null -eq $group) {
        throw "Vanguarr.csproj has no Version for $Framework"
    }
    return [string]$group.Version
}

if (Test-Path $stageRoot) {
    Remove-Item -LiteralPath $stageRoot -Recurse -Force
}

New-Item -ItemType Directory -Force -Path $stageRoot | Out-Null
New-Item -ItemType Directory -Force -Path $distDir | Out-Null

foreach ($target in $targets) {
    $framework = $target.Framework
    $version = Get-TargetVersion -Project $projectXml -Framework $framework
    $buildOutput = Join-Path $root ("Vanguarr\bin\{0}\{1}" -f $Configuration, $framework)
    $stageDir = Join-Path $stageRoot $framework
    $zipName = "vanguarr-$version-jf$($target.JellyfinVersion).zip"
    $zipPath = Join-Path $distDir $zipName

    dotnet build $projectPath -c $Configuration -f $framework | Out-Host

    New-Item -ItemType Directory -Force -Path $stageDir | Out-Null
    Copy-Item -LiteralPath (Join-Path $buildOutput "Vanguarr.dll") -Destination $stageDir

    if (Test-Path $zipPath) {
        Remove-Item -LiteralPath $zipPath -Force
    }

    Compress-Archive -Path (Join-Path $stageDir "*") -DestinationPath $zipPath

    $checksum = (Get-FileHash -LiteralPath $zipPath -Algorithm MD5).Hash.ToLowerInvariant()

    Write-Host "Packaged plugin: $zipPath"
    Write-Host "Jellyfin version: $($target.JellyfinVersion)"
    Write-Host "targetAbi: $($target.TargetAbi)"
    Write-Host "Plugin version: $version"
    Write-Host "MD5 checksum: $checksum"
}
