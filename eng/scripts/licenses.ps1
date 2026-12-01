#requires -Version 7.0
<#
.SYNOPSIS
    Generates artifacts/THIRD-PARTY-LICENSES.md offline from restored src/ project.assets.json files.
.DESCRIPTION
    Implements tech-design-p6-p9 §6.2:
    - Reads every packable src/**/*.csproj's obj/project.assets.json without any network access.
    - Resolves local .nuspec metadata from NuGet packageFolders to extract package ID, version,
      SPDX license expression (or license file / legacy licenseUrl), and projectUrl.
    - Excludes non-shipping test/benchmark projects outside src/.
    - Scrubs local machine and user profile paths from all outputs.
.PARAMETER OutputPath
    Repository-relative output path inside artifacts/. Defaults to 'artifacts/THIRD-PARTY-LICENSES.md'.
#>
[CmdletBinding()]
param(
    [ValidatePattern('^[A-Za-z0-9._/\\-]+$')]
    [string] $OutputPath = 'artifacts/THIRD-PARTY-LICENSES.md'
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..' '..')).Path

function Resolve-ArtifactsOutputPath {
    param(
        [string] $RootPath,
        [string] $RelativeTarget
    )

    if ([IO.Path]::IsPathRooted($RelativeTarget)) {
        throw "-OutputPath must be a repository-relative path under artifacts/."
    }

    $artifactsFull = [IO.Path]::GetFullPath((Join-Path $RootPath 'artifacts')).TrimEnd('\', '/')
    $artifactsPrefix = $artifactsFull + [IO.Path]::DirectorySeparatorChar
    $targetFull = [IO.Path]::GetFullPath((Join-Path $RootPath $RelativeTarget))

    if (-not $targetFull.StartsWith($artifactsPrefix, [StringComparison]::OrdinalIgnoreCase)) {
        throw "-OutputPath must resolve inside ./artifacts/."
    }

    return $targetFull
}

function Get-NuspecMetadata {
    param(
        [string[]] $PackageFolders,
        [string] $RelativePackagePath,
        [string[]] $PackageFiles,
        [string] $PackageId
    )

    $nuspecRelative = @($PackageFiles | Where-Object { $_ -like '*.nuspec' } | Select-Object -First 1)
    if ($nuspecRelative.Count -eq 0 -or [string]::IsNullOrWhiteSpace($nuspecRelative[0])) {
        $nuspecRelative = @("$($PackageId.ToLowerInvariant()).nuspec")
    }

    foreach ($folder in $PackageFolders) {
        if ([string]::IsNullOrWhiteSpace($folder)) { continue }
        $candidate = Join-Path $folder (Join-Path $RelativePackagePath $nuspecRelative[0])
        if (-not (Test-Path $candidate)) { continue }

        [xml]$doc = Get-Content -Path $candidate -Raw
        $meta = $doc.SelectSingleNode('//*[local-name()="metadata"]')
        if (-not $meta) { break }

        $licenseNode = $meta.SelectSingleNode('*[local-name()="license"]')
        $licenseUrlNode = $meta.SelectSingleNode('*[local-name()="licenseUrl"]')
        $projectUrlNode = $meta.SelectSingleNode('*[local-name()="projectUrl"]')

        $licenseDisplay = 'Unspecified'
        if ($licenseNode) {
            $licType = $licenseNode.GetAttribute('type')
            $licText = $licenseNode.InnerText.Trim()
            if ($licType -eq 'expression' -and -not [string]::IsNullOrWhiteSpace($licText)) {
                $licenseDisplay = $licText
            }
            elseif ($licType -eq 'file' -and -not [string]::IsNullOrWhiteSpace($licText)) {
                $licenseDisplay = "Bundled file ($licText)"
            }
            elseif (-not [string]::IsNullOrWhiteSpace($licText)) {
                $licenseDisplay = $licText
            }
        }
        elseif ($licenseUrlNode -and -not [string]::IsNullOrWhiteSpace($licenseUrlNode.InnerText)) {
            $licenseDisplay = "Legacy URL: $($licenseUrlNode.InnerText.Trim())"
        }

        $projectUrl = if ($projectUrlNode -and -not [string]::IsNullOrWhiteSpace($projectUrlNode.InnerText)) {
            $projectUrlNode.InnerText.Trim()
        }
        else {
            '-'
        }

        return [pscustomobject]@{
            License    = $licenseDisplay
            ProjectUrl = $projectUrl
        }
    }

    throw "Offline .nuspec lookup failed for package '$PackageId'. Ensure NuGet packages are restored locally."
}

Push-Location $repoRoot
try {
    $resolvedOutput = Resolve-ArtifactsOutputPath -RootPath $repoRoot -RelativeTarget $OutputPath
    $outputDir = Split-Path $resolvedOutput -Parent
    New-Item -ItemType Directory -Force -Path $outputDir | Out-Null

    $srcProjects = @(Get-ChildItem -Path (Join-Path $repoRoot 'src') -Filter '*.csproj' -Recurse | Where-Object {
            $segments = $_.FullName.Split([IO.Path]::DirectorySeparatorChar, [IO.Path]::AltDirectorySeparatorChar)
            -not ($segments -contains 'bin' -or $segments -contains 'obj')
        } | Sort-Object FullName)

    if ($srcProjects.Count -eq 0) {
        throw "No .csproj files found under ./src."
    }

    $discovered = @{}
    foreach ($proj in $srcProjects) {
        [xml]$projDoc = Get-Content -Path $proj.FullName -Raw
        $isPackableNodes = @($projDoc.SelectNodes('//IsPackable'))
        $isPackableLast = if ($isPackableNodes.Count -gt 0) { $isPackableNodes[-1].InnerText.Trim() } else { $null }
        if ($isPackableLast -and $isPackableLast.Equals('false', [StringComparison]::OrdinalIgnoreCase)) {
            continue
        }

        $pkgIdNode = $projDoc.SelectSingleNode('//PackageId')
        $srcPackageName = if ($pkgIdNode -and -not [string]::IsNullOrWhiteSpace($pkgIdNode.InnerText)) {
            $pkgIdNode.InnerText.Trim()
        }
        else {
            [IO.Path]::GetFileNameWithoutExtension($proj.Name)
        }

        $assetsPath = Join-Path (Split-Path $proj.FullName -Parent) (Join-Path 'obj' 'project.assets.json')
        if (-not (Test-Path $assetsPath)) {
            $relAssets = [IO.Path]::GetRelativePath($repoRoot, $assetsPath)
            throw "Missing '$relAssets'. Run 'dotnet restore Aster.slnx' first (licenses.ps1 runs strictly offline)."
        }

        $assets = Get-Content -Path $assetsPath -Raw | ConvertFrom-Json
        $packageFolders = @($assets.packageFolders.PSObject.Properties.Name)

        foreach ($libProp in $assets.libraries.PSObject.Properties) {
            if ($libProp.Value.type -ne 'package') {
                continue
            }

            $parts = $libProp.Name.Split('/', 2)
            $pkgId = $parts[0]
            $pkgVer = $parts[1]
            $key = "$($pkgId.ToLowerInvariant())/$pkgVer"

            if (-not $discovered.ContainsKey($key)) {
                $files = @($libProp.Value.files)
                $meta = Get-NuspecMetadata -PackageFolders $packageFolders -RelativePackagePath $libProp.Value.path -PackageFiles $files -PackageId $pkgId
                $discovered[$key] = [pscustomobject]@{
                    Id         = $pkgId
                    Version    = $pkgVer
                    License    = $meta.License
                    ProjectUrl = $meta.ProjectUrl
                    UsedBy     = [System.Collections.Generic.SortedSet[string]]::new([StringComparer]::Ordinal)
                }
            }

            $null = $discovered[$key].UsedBy.Add($srcPackageName)
        }
    }

    $entries = @($discovered.Values | Sort-Object Id, Version)
    if ($entries.Count -eq 0) {
        throw "No third-party NuGet package dependencies were discovered in ./src/*/obj/project.assets.json."
    }

    $sb = [System.Text.StringBuilder]::new()
    $null = $sb.AppendLine('# Third-Party Licenses (ASTER Shipping Packages)')
    $null = $sb.AppendLine()
    $null = $sb.AppendLine("Generated offline from ``src/**/obj/project.assets.json`` and local NuGet ``.nuspec`` metadata across ``net8.0``, ``net10.0``, ``net11.0``, and ``netstandard2.0`` (Roslyn analyzers).")
    $null = $sb.AppendLine()
    $null = $sb.AppendLine("- **Discovered package entries (unique Id + Version):** $($entries.Count)")
    $null = $sb.AppendLine('- **Scope:** Packable libraries and source generators under `src/` (excludes test, benchmark, and sample dependencies).')
    $null = $sb.AppendLine()
    $null = $sb.AppendLine('| Package | Version | License | Project URL | Referenced By (`src/`) |')
    $null = $sb.AppendLine('|---|---|---|---|---|')

    foreach ($e in $entries) {
        $usedByText = ($e.UsedBy -join ', ')
        $projUrlText = if ($e.ProjectUrl -eq '-') { '-' } else { "<$($e.ProjectUrl)>" }
        $null = $sb.AppendLine("| ``$($e.Id)`` | ``$($e.Version)`` | $($e.License) | $projUrlText | $usedByText |")
    }

    $content = $sb.ToString()

    # Defense-in-depth privacy check: never emit local repo or user home paths.
    foreach ($sensitive in @($repoRoot, $HOME, $env:USERPROFILE)) {
        if (-not [string]::IsNullOrWhiteSpace($sensitive) -and $content.Contains($sensitive, [StringComparison]::OrdinalIgnoreCase)) {
            throw "Generated license report unexpectedly contained a local path; aborting."
        }
    }

    [System.IO.File]::WriteAllText($resolvedOutput, $content, [System.Text.UTF8Encoding]::new($false))
    $relOut = [IO.Path]::GetRelativePath($repoRoot, $resolvedOutput).Replace('\', '/')
    Write-Host "Wrote ./$relOut ($($entries.Count) unique package/version entries)."
}
finally {
    Pop-Location
}
