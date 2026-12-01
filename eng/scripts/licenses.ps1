#requires -Version 7.0
<#
.SYNOPSIS
    Generates artifacts/THIRD-PARTY-LICENSES.md offline from restored src/ project.assets.json files.
.DESCRIPTION
    Implements tech-design-p6-p9 §6.2:
    - Reads every packable src/**/*.csproj's obj/project.assets.json without any network access.
    - Resolves local .nuspec metadata from NuGet packageFolders to extract package ID, version,
      SPDX license expression (or license file / legacy licenseUrl), and projectUrl.
    - Separates shipping package dependencies from build-time only packages (PrivateAssets,
      developmentDependency, analyzer-only packages, and SuppressDependenciesWhenPacking projects).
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

    $bundledLicenseFiles = @(
        $PackageFiles | Where-Object {
            $_ -notlike '*/*' -and $_ -match '^(LICENSE|LICENSES|COPYING)(\.(txt|md))?$'
        }
    )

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
        $devDepNode = $meta.SelectSingleNode('*[local-name()="developmentDependency"]')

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
            $urlText = $licenseUrlNode.InnerText.Trim()
            if ($bundledLicenseFiles.Count -gt 0) {
                $licenseDisplay = "Legacy URL: $urlText (bundled $($bundledLicenseFiles[0]))"
            }
            else {
                $licenseDisplay = "Legacy URL: $urlText"
            }
        }
        elseif ($bundledLicenseFiles.Count -gt 0) {
            $licenseDisplay = "Bundled file ($($bundledLicenseFiles[0]))"
        }

        $projectUrl = if ($projectUrlNode -and -not [string]::IsNullOrWhiteSpace($projectUrlNode.InnerText)) {
            $projectUrlNode.InnerText.Trim()
        }
        else {
            '-'
        }

        $isDevDependency = ($null -ne $devDepNode -and $devDepNode.InnerText.Trim().Equals('true', [StringComparison]::OrdinalIgnoreCase))

        return [pscustomobject]@{
            License                 = $licenseDisplay
            ProjectUrl              = $projectUrl
            IsDevelopmentDependency = $isDevDependency
        }
    }

    throw "Offline .nuspec lookup failed for package '$PackageId'. Ensure NuGet packages are restored locally."
}

function Add-PackageEntry {
    param(
        [hashtable] $Map,
        [string] $Key,
        [string] $PackageId,
        [string] $PackageVersion,
        [pscustomobject] $Metadata,
        [string] $ProjectName
    )

    if (-not $Map.ContainsKey($Key)) {
        $Map[$Key] = [pscustomobject]@{
            Id         = $PackageId
            Version    = $PackageVersion
            License    = $Metadata.License
            ProjectUrl = $Metadata.ProjectUrl
            UsedBy     = [System.Collections.Generic.SortedSet[string]]::new([StringComparer]::Ordinal)
        }
    }

    $null = $Map[$Key].UsedBy.Add($ProjectName)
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

    $shippingMap = @{}
    $buildOnlyMap = @{}
    $metadataCache = @{}

    foreach ($proj in $srcProjects) {
        [xml]$projDoc = Get-Content -Path $proj.FullName -Raw
        $isPackableNodes = @($projDoc.SelectNodes('//IsPackable'))
        $isPackableLast = if ($isPackableNodes.Count -gt 0) { $isPackableNodes[-1].InnerText.Trim() } else { $null }
        if ($isPackableLast -and $isPackableLast.Equals('false', [StringComparison]::OrdinalIgnoreCase)) {
            continue
        }

        $supNode = $projDoc.SelectSingleNode('//SuppressDependenciesWhenPacking')
        $suppressAllWhenPacking = ($null -ne $supNode -and $supNode.InnerText.Trim().Equals('true', [StringComparison]::OrdinalIgnoreCase))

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

        $pkgIsBuildOnlyInAssets = @{}
        $pkgMetaInAssets = @{}
        foreach ($libProp in $assets.libraries.PSObject.Properties) {
            if ($libProp.Value.type -ne 'package') {
                continue
            }
            $parts = $libProp.Name.Split('/', 2)
            $pkgId = $parts[0]
            $pkgVer = $parts[1]
            $key = "$($pkgId.ToLowerInvariant())/$pkgVer"
            $files = @($libProp.Value.files)

            if (-not $metadataCache.ContainsKey($key)) {
                $metadataCache[$key] = Get-NuspecMetadata -PackageFolders $packageFolders -RelativePackagePath $libProp.Value.path -PackageFiles $files -PackageId $pkgId
            }
            $meta = $metadataCache[$key]
            $pkgMetaInAssets[$libProp.Name] = $meta

            $hasAnalyzers = @($files | Where-Object { $_ -like 'analyzers/*' }).Count -gt 0
            $hasRealLib = @($files | Where-Object { $_ -like 'lib/*/*.dll' -or $_ -like 'runtimes/*' -or $_ -like 'ref/*/*.dll' }).Count -gt 0
            $pkgIsBuildOnlyInAssets[$libProp.Name] = $meta.IsDevelopmentDependency -or ($hasAnalyzers -and -not $hasRealLib)
        }

        $visitedShippingInProject = [System.Collections.Generic.HashSet[string]]::new([StringComparer]::OrdinalIgnoreCase)

        if (-not $suppressAllWhenPacking) {
            foreach ($targetProp in $assets.targets.PSObject.Properties) {
                $tfmKey = $targetProp.Name.Split('/')[0]
                $fwProp = $assets.project.frameworks.PSObject.Properties[$tfmKey]
                $targetEntries = $targetProp.Value.PSObject.Properties

                $targetByPrefix = @{}
                foreach ($tEntry in $targetEntries) {
                    $tId = $tEntry.Name.Split('/', 2)[0].ToLowerInvariant()
                    $targetByPrefix[$tId] = $tEntry
                }

                $queue = [System.Collections.Generic.Queue[object]]::new()
                $visitedTarget = [System.Collections.Generic.HashSet[string]]::new([StringComparer]::OrdinalIgnoreCase)

                if ($fwProp -and $fwProp.Value.PSObject.Properties['dependencies']) {
                    foreach ($depProp in $fwProp.Value.dependencies.PSObject.Properties) {
                        $supProp = $depProp.Value.PSObject.Properties['suppressParent']
                        if ($supProp -and $supProp.Value -eq 'All') {
                            continue
                        }
                        $depIdLower = $depProp.Name.ToLowerInvariant()
                        if ($targetByPrefix.ContainsKey($depIdLower)) {
                            $tEntry = $targetByPrefix[$depIdLower]
                            if ($tEntry.Value.type -eq 'package' -and $pkgIsBuildOnlyInAssets[$tEntry.Name]) {
                                continue
                            }
                            if ($visitedTarget.Add($tEntry.Name)) {
                                $queue.Enqueue($tEntry)
                            }
                        }
                    }
                }

                # Also seed from project references in this target so transitive NuGet deps are attributed accurately.
                foreach ($tEntry in $targetEntries) {
                    if ($tEntry.Value.type -eq 'project' -and $visitedTarget.Add($tEntry.Name)) {
                        $queue.Enqueue($tEntry)
                    }
                }

                while ($queue.Count -gt 0) {
                    $cur = $queue.Dequeue()
                    if ($cur.Value.type -eq 'package') {
                        $null = $visitedShippingInProject.Add($cur.Name)
                    }
                    $depsProp = $cur.Value.PSObject.Properties['dependencies']
                    if (-not $depsProp) { continue }
                    foreach ($childDep in $depsProp.Value.PSObject.Properties) {
                        $childLower = $childDep.Name.ToLowerInvariant()
                        if (-not $targetByPrefix.ContainsKey($childLower)) { continue }
                        $childEntry = $targetByPrefix[$childLower]
                        if ($childEntry.Value.type -eq 'package' -and $pkgIsBuildOnlyInAssets[$childEntry.Name]) {
                            continue
                        }
                        if ($visitedTarget.Add($childEntry.Name)) {
                            $queue.Enqueue($childEntry)
                        }
                    }
                }
            }
        }

        foreach ($libProp in $assets.libraries.PSObject.Properties) {
            if ($libProp.Value.type -ne 'package') {
                continue
            }

            $parts = $libProp.Name.Split('/', 2)
            $pkgId = $parts[0]
            $pkgVer = $parts[1]
            $key = "$($pkgId.ToLowerInvariant())/$pkgVer"
            $meta = $pkgMetaInAssets[$libProp.Name]

            if ($visitedShippingInProject.Contains($libProp.Name)) {
                Add-PackageEntry -Map $shippingMap -Key $key -PackageId $pkgId -PackageVersion $pkgVer -Metadata $meta -ProjectName $srcPackageName
            }
            else {
                Add-PackageEntry -Map $buildOnlyMap -Key $key -PackageId $pkgId -PackageVersion $pkgVer -Metadata $meta -ProjectName $srcPackageName
            }
        }
    }

    $shippingEntries = @($shippingMap.Values | Sort-Object Id, Version)
    if ($shippingEntries.Count -eq 0) {
        throw "No shipping third-party NuGet package dependencies were discovered in ./src/*/obj/project.assets.json."
    }

    $buildOnlyEntries = @(
        $buildOnlyMap.GetEnumerator() |
        Where-Object { -not $shippingMap.ContainsKey($_.Key) } |
        ForEach-Object { $_.Value } |
        Sort-Object Id, Version
    )

    $sb = [System.Text.StringBuilder]::new()
    $null = $sb.AppendLine('# Third-Party Licenses (ASTER Shipping Packages)')
    $null = $sb.AppendLine()
    $null = $sb.AppendLine("Generated offline from ``src/**/obj/project.assets.json`` and local NuGet ``.nuspec`` metadata across ``net8.0``, ``net10.0``, ``net11.0``, and ``netstandard2.0`` (Roslyn analyzers).")
    $null = $sb.AppendLine()
    $null = $sb.AppendLine("- **Shipping package dependencies (unique Id + Version):** $($shippingEntries.Count)")
    $null = $sb.AppendLine("- **Build-time only / analyzer packages (unique Id + Version, not redistributed):** $($buildOnlyEntries.Count)")
    $null = $sb.AppendLine('- **Scope:** Packable libraries and source generators under `src/` (excludes test, benchmark, and sample dependencies).')
    $null = $sb.AppendLine()
    $null = $sb.AppendLine('## Shipping Package Dependencies')
    $null = $sb.AppendLine()
    $null = $sb.AppendLine('| Package | Version | License | Project URL | Referenced By (`src/`) |')
    $null = $sb.AppendLine('|---|---|---|---|---|')

    foreach ($e in $shippingEntries) {
        $usedByText = ($e.UsedBy -join ', ')
        $projUrlText = if ($e.ProjectUrl -eq '-') { '-' } else { "<$($e.ProjectUrl)>" }
        $null = $sb.AppendLine("| ``$($e.Id)`` | ``$($e.Version)`` | $($e.License) | $projUrlText | $usedByText |")
    }

    if ($buildOnlyEntries.Count -gt 0) {
        $null = $sb.AppendLine()
        $null = $sb.AppendLine('## Build-Time Only Packages (`PrivateAssets` / Analyzers — Not Redistributed)')
        $null = $sb.AppendLine()
        $null = $sb.AppendLine('These packages are used solely at compile/build time (e.g. `PrivateAssets="all"`, analyzer-only packages, or suppressed dependencies of Roslyn source generators) and are not declared as runtime dependencies of any shipped `.nupkg`.')
        $null = $sb.AppendLine()
        $null = $sb.AppendLine('| Package | Version | License | Project URL | Used At Build Time By (`src/`) |')
        $null = $sb.AppendLine('|---|---|---|---|---|')

        foreach ($e in $buildOnlyEntries) {
            $usedByText = ($e.UsedBy -join ', ')
            $projUrlText = if ($e.ProjectUrl -eq '-') { '-' } else { "<$($e.ProjectUrl)>" }
            $null = $sb.AppendLine("| ``$($e.Id)`` | ``$($e.Version)`` | $($e.License) | $projUrlText | $usedByText |")
        }
    }

    $content = $sb.ToString()

    # Defense-in-depth privacy check: never emit local repo or user home paths.
    $sensitiveCandidates = [System.Collections.Generic.List[string]]::new()
    foreach ($p in @($repoRoot, $HOME, $env:USERPROFILE)) {
        if ([string]::IsNullOrWhiteSpace($p)) { continue }
        $sensitiveCandidates.Add($p)
        $fwd = $p.Replace('\', '/')
        if ($fwd -ne $p) { $sensitiveCandidates.Add($fwd) }
    }
    foreach ($sensitive in $sensitiveCandidates) {
        if ($content.Contains($sensitive, [StringComparison]::OrdinalIgnoreCase)) {
            throw "Generated license report unexpectedly contained a local path; aborting."
        }
    }

    [System.IO.File]::WriteAllText($resolvedOutput, $content, [System.Text.UTF8Encoding]::new($false))
    $relOut = [IO.Path]::GetRelativePath($repoRoot, $resolvedOutput).Replace('\', '/')
    Write-Host "Wrote ./$relOut ($($shippingEntries.Count) shipping, $($buildOnlyEntries.Count) build-time only entries)."
}
finally {
    Pop-Location
}
