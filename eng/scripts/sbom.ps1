#requires -Version 7.0
<#
.SYNOPSIS
    Packs ASTER src/ NuGet packages, verifies only src/ IsPackable packages are produced,
    writes artifacts/SHA256SUMS, and generates an SPDX 2.2 SBOM via local sbom-tool.
.DESCRIPTION
    Implements tech-design-p6-p9 §6.2 and §R1.14 (NIT17/NIT18):
    - Packs Aster.slnx in Release (or specified Configuration) into artifacts/.
    - Verifies every .nupkg in artifacts/ belongs to a packable project under src/
      and that no test, sample, or benchmark package was emitted.
    - Generates artifacts/SHA256SUMS over all .nupkg and .snupkg artifacts.
    - Runs `dotnet tool run sbom-tool -- generate` against the validated src/ .nupkg and .snupkg files
      to produce artifacts/_manifest/spdx_2.2/manifest.spdx.json and validates the manifest.
.PARAMETER Configuration
    Build configuration ('Release' or 'Debug'). Defaults to 'Release'.
.PARAMETER Version
    Optional SemVer 2.0 package version override (e.g. '1.0.0-rc.1'). Defaults to <Version> in Directory.Build.props.
.PARAMETER ReleaseBuild
    Passes -p:AsterReleaseBuild=true to dotnet pack (enforces release-build API checks per NIT17).
.PARAMETER SkipPack
    Skips dotnet pack and validates/checksums/generates SBOM from existing packages in artifacts/.
#>
[CmdletBinding()]
param(
    [ValidateSet('Release', 'Debug')]
    [string] $Configuration = 'Release',

    [ValidatePattern('^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-((0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)(\.(0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*))*))?$')]
    [string] $Version,

    [switch] $ReleaseBuild,

    [switch] $SkipPack
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

Add-Type -AssemblyName System.IO.Compression.FileSystem

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..' '..')).Path

function Format-SafePath {
    param([string] $Text)
    if ([string]::IsNullOrEmpty($Text)) { return $Text }
    $result = $Text
    $replacements = [System.Collections.Generic.List[object]]::new()
    foreach ($pair in @(
            @{ Path = $repoRoot; Alias = '.' },
            @{ Path = $HOME; Alias = '~' },
            @{ Path = $env:USERPROFILE; Alias = '~' }
        )) {
        if ([string]::IsNullOrWhiteSpace($pair.Path)) { continue }
        $replacements.Add([pscustomobject]@{ Pattern = $pair.Path; Alias = $pair.Alias })
        $fwd = $pair.Path.Replace('\', '/')
        if ($fwd -ne $pair.Path) {
            $replacements.Add([pscustomobject]@{ Pattern = $fwd; Alias = $pair.Alias })
        }
    }
    foreach ($item in ($replacements | Sort-Object { $_.Pattern.Length } -Descending)) {
        $result = [regex]::Replace($result, [regex]::Escape($item.Pattern), $item.Alias, [System.Text.RegularExpressions.RegexOptions]::IgnoreCase)
    }
    return $result
}

function Get-RepoDefaultVersion {
    param([string] $PropsPath)
    if (-not (Test-Path $PropsPath)) {
        throw "Directory.Build.props not found at ./Directory.Build.props"
    }
    [xml]$xml = Get-Content -Path $PropsPath -Raw
    $verNode = $xml.SelectSingleNode('/Project/PropertyGroup/Version')
    if (-not $verNode -or [string]::IsNullOrWhiteSpace($verNode.InnerText)) {
        throw "Unable to read <Version> from ./Directory.Build.props"
    }
    return $verNode.InnerText.Trim()
}

function Get-ExpectedSrcPackablePackages {
    param([string] $RootPath)

    # Guard: no project outside src/ may declare IsPackable=true.
    $allProjects = @(Get-ChildItem -Path $RootPath -Filter '*.csproj' -Recurse | Where-Object {
            $segments = $_.FullName.Split([IO.Path]::DirectorySeparatorChar, [IO.Path]::AltDirectorySeparatorChar)
            -not ($segments -contains 'bin' -or $segments -contains 'obj' -or $segments -contains 'artifacts' -or $segments -contains 'BenchmarkDotNet.Artifacts')
        })

    $srcDir = (Join-Path $RootPath 'src') + [IO.Path]::DirectorySeparatorChar
    $expected = @{}
    foreach ($proj in $allProjects) {
        [xml]$doc = Get-Content -Path $proj.FullName -Raw
        $isPackableNodes = @($doc.SelectNodes('//IsPackable'))
        $isPackableLast = if ($isPackableNodes.Count -gt 0) { $isPackableNodes[-1].InnerText.Trim() } else { $null }

        if (-not $proj.FullName.StartsWith($srcDir, [StringComparison]::OrdinalIgnoreCase)) {
            if ($isPackableLast -and $isPackableLast.Equals('true', [StringComparison]::OrdinalIgnoreCase)) {
                $rel = [IO.Path]::GetRelativePath($RootPath, $proj.FullName)
                throw "Non-src project declares IsPackable=true: $rel"
            }
            continue
        }

        # src/Directory.Build.props enables IsPackable=true for all src/** unless explicitly overridden to false.
        if ($isPackableLast -and $isPackableLast.Equals('false', [StringComparison]::OrdinalIgnoreCase)) {
            continue
        }

        $pkgIdNode = $doc.SelectSingleNode('//PackageId')
        $packageId = if ($pkgIdNode -and -not [string]::IsNullOrWhiteSpace($pkgIdNode.InnerText)) {
            $pkgIdNode.InnerText.Trim()
        }
        else {
            [IO.Path]::GetFileNameWithoutExtension($proj.Name)
        }
        $expected[$packageId] = [IO.Path]::GetRelativePath($RootPath, $proj.FullName)
    }

    if ($expected.Count -eq 0) {
        throw "No packable projects found under ./src"
    }

    return $expected
}

function Read-NupkgMetadata {
    param([string] $PackagePath)
    try {
        $zip = [System.IO.Compression.ZipFile]::OpenRead($PackagePath)
    }
    catch {
        throw "Invalid NuGet archive '$(Split-Path $PackagePath -Leaf)': $(Format-SafePath -Text $_.Exception.Message)"
    }
    try {
        $nuspecEntry = $zip.Entries | Where-Object { $_.FullName -notlike '*/*' -and $_.FullName.EndsWith('.nuspec', [StringComparison]::OrdinalIgnoreCase) } | Select-Object -First 1
        if (-not $nuspecEntry) {
            throw "Package '$(Split-Path $PackagePath -Leaf)' does not contain a root .nuspec entry."
        }
        $reader = [System.IO.StreamReader]::new($nuspecEntry.Open())
        try {
            [xml]$nuspec = $reader.ReadToEnd()
        }
        finally {
            $reader.Dispose()
        }
        $nsMgr = [System.Xml.XmlNamespaceManager]::new($nuspec.NameTable)
        $nsUri = $nuspec.DocumentElement.NamespaceURI
        if ($nsUri) {
            $nsMgr.AddNamespace('n', $nsUri)
            $idNode = $nuspec.SelectSingleNode('/n:package/n:metadata/n:id', $nsMgr)
            $verNode = $nuspec.SelectSingleNode('/n:package/n:metadata/n:version', $nsMgr)
        }
        else {
            $idNode = $nuspec.SelectSingleNode('/package/metadata/id')
            $verNode = $nuspec.SelectSingleNode('/package/metadata/version')
        }
        if (-not $idNode -or -not $verNode) {
            throw "Package '$(Split-Path $PackagePath -Leaf)' .nuspec is missing <id> or <version>."
        }
        return [pscustomobject]@{
            Id      = $idNode.InnerText.Trim()
            Version = $verNode.InnerText.Trim()
        }
    }
    finally {
        $zip.Dispose()
    }
}

Push-Location $repoRoot
$buildListFile = $null
try {
    $resolvedVersion = if ($PSBoundParameters.ContainsKey('Version') -and -not [string]::IsNullOrWhiteSpace($Version)) {
        $Version
    }
    else {
        Get-RepoDefaultVersion -PropsPath (Join-Path $repoRoot 'Directory.Build.props')
    }

    if ($resolvedVersion -notmatch '^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-((0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)(\.(0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*))*))?$') {
        throw "Resolved version '$resolvedVersion' is not a valid SemVer 2.0 string."
    }

    $expectedPackages = Get-ExpectedSrcPackablePackages -RootPath $repoRoot
    $artifactsDir = Join-Path $repoRoot 'artifacts'
    New-Item -ItemType Directory -Force -Path $artifactsDir | Out-Null

    if (-not $SkipPack) {
        # Clear prior package/SBOM outputs in artifacts/ without disturbing unrelated subfolders (e.g. bench/).
        Get-ChildItem -Path $artifactsDir -File | Where-Object {
            $_.Extension -in @('.nupkg', '.snupkg') -or $_.Name -eq 'SHA256SUMS'
        } | Remove-Item -Force

        $manifestDir = Join-Path $artifactsDir '_manifest'
        if (Test-Path $manifestDir) {
            Remove-Item -Path $manifestDir -Recurse -Force
        }

        $packArgs = [System.Collections.Generic.List[string]]@(
            'pack', 'Aster.slnx', '-c', $Configuration, '-o', $artifactsDir
        )
        if ($PSBoundParameters.ContainsKey('Version') -and -not [string]::IsNullOrWhiteSpace($Version)) {
            $packArgs.Add("-p:Version=$resolvedVersion")
        }
        if ($ReleaseBuild) {
            $packArgs.Add('-p:AsterReleaseBuild=true')
        }

        Write-Host "Packing ./Aster.slnx ($Configuration, version $resolvedVersion) -> ./artifacts ..."
        $packOut = & dotnet @packArgs 2>&1
        $packExit = $LASTEXITCODE
        if ($packOut) {
            $packOut | ForEach-Object { Write-Host (Format-SafePath -Text ([string]$_)) }
        }
        if ($packExit -ne 0) {
            throw "dotnet pack failed with exit code $packExit."
        }
    }

    # Validate that artifacts/ contains strictly the expected src/** IsPackable .nupkg files (no test/sample packages).
    $nupkgs = @(Get-ChildItem -Path $artifactsDir -Filter '*.nupkg' -File | Sort-Object Name)
    if ($nupkgs.Count -eq 0) {
        throw "No .nupkg files found in ./artifacts."
    }

    $foundIds = [System.Collections.Generic.HashSet[string]]::new([StringComparer]::OrdinalIgnoreCase)
    $actualHashes = [ordered]@{}
    foreach ($pkg in $nupkgs) {
        $meta = Read-NupkgMetadata -PackagePath $pkg.FullName
        if (-not $expectedPackages.ContainsKey($meta.Id)) {
            throw "Forbidden non-src package detected in ./artifacts: $($pkg.Name) (PackageId '$($meta.Id)'). Only src/** IsPackable=true packages are allowed."
        }
        if (-not $meta.Version.Equals($resolvedVersion, [StringComparison]::OrdinalIgnoreCase)) {
            throw "Version mismatch for $($pkg.Name): expected '$resolvedVersion', found '$($meta.Version)'."
        }
        if (-not $foundIds.Add($meta.Id)) {
            throw "Duplicate package ID '$($meta.Id)' in ./artifacts."
        }
        $actualHashes[$pkg.Name] = (Get-FileHash -Path $pkg.FullName -Algorithm SHA256).Hash.ToLowerInvariant()
    }

    foreach ($expectedId in ($expectedPackages.Keys | Sort-Object)) {
        if (-not $foundIds.Contains($expectedId)) {
            throw "Missing expected src/ package '$expectedId' ($resolvedVersion) in ./artifacts."
        }
    }

    # Verify .snupkg symbol packages exist and belong strictly to expected src/** PackageIds.
    $snupkgs = @(Get-ChildItem -Path $artifactsDir -Filter '*.snupkg' -File | Sort-Object Name)
    if ($snupkgs.Count -eq 0) {
        throw "No .snupkg symbol packages found in ./artifacts."
    }
    foreach ($spkg in $snupkgs) {
        $expectedStem = "$($spkg.Name)" -replace ('\.' + [regex]::Escape($resolvedVersion) + '\.snupkg$'), ''
        if (-not $expectedPackages.ContainsKey($expectedStem)) {
            throw "Forbidden non-src symbol package detected in ./artifacts: $($spkg.Name)"
        }
        $actualHashes[$spkg.Name] = (Get-FileHash -Path $spkg.FullName -Algorithm SHA256).Hash.ToLowerInvariant()
    }

    # Write deterministic SHA256SUMS on pack, or verify existing SHA256SUMS when -SkipPack is used.
    $sumsPath = Join-Path $artifactsDir 'SHA256SUMS'
    if ($SkipPack -and (Test-Path $sumsPath)) {
        $recordedSums = @{}
        foreach ($line in (Get-Content -Path $sumsPath)) {
            if ([string]::IsNullOrWhiteSpace($line)) { continue }
            if ($line -notmatch '^([0-9a-f]{64})  (.+)$') {
                throw "Malformed line in ./artifacts/SHA256SUMS: '$line'"
            }
            $recordedSums[$Matches[2]] = $Matches[1]
        }
        foreach ($entry in $actualHashes.GetEnumerator()) {
            if (-not $recordedSums.ContainsKey($entry.Key)) {
                throw "./artifacts/SHA256SUMS is missing '$($entry.Key)'."
            }
            if ($recordedSums[$entry.Key] -ne $entry.Value) {
                throw "SHA256SUMS mismatch for '$($entry.Key)'."
            }
        }
        foreach ($recordedKey in $recordedSums.Keys) {
            if (-not $actualHashes.Contains($recordedKey)) {
                throw "./artifacts/SHA256SUMS references missing artifact '$recordedKey'."
            }
        }
        Write-Host "Verified existing ./artifacts/SHA256SUMS ($($actualHashes.Count) files)."
    }
    else {
        $sumLines = foreach ($entry in $actualHashes.GetEnumerator()) {
            "$($entry.Value)  $($entry.Key)"
        }
        [System.IO.File]::WriteAllText($sumsPath, (($sumLines -join "`n") + "`n"), [System.Text.UTF8Encoding]::new($false))
        Write-Host "Wrote ./artifacts/SHA256SUMS ($($actualHashes.Count) files)."
    }

    # Regenerate clean SBOM covering strictly the validated src/ .nupkg and .snupkg files.
    $manifestDir = Join-Path $artifactsDir '_manifest'
    if (Test-Path $manifestDir) {
        Remove-Item -Path $manifestDir -Recurse -Force
    }

    $buildListFile = Join-Path $artifactsDir '.sbom-build-list.tmp'
    $artifactPaths = @($nupkgs + $snupkgs | ForEach-Object { $_.FullName })
    $nl = [Environment]::NewLine
    [System.IO.File]::WriteAllText($buildListFile, (($artifactPaths -join $nl) + $nl), [System.Text.UTF8Encoding]::new($false))

    Write-Host "Generating SPDX 2.2 SBOM via local sbom-tool ($($nupkgs.Count) .nupkg + $($snupkgs.Count) .snupkg) ..."
    $srcPath = Join-Path $repoRoot 'src'
    $sbomArgs = @(
        'tool', 'run', 'sbom-tool', '--', 'generate',
        '-b', $artifactsDir,
        '-bc', $srcPath,
        '-bl', $buildListFile,
        '-pn', 'ASTER',
        '-pv', $resolvedVersion,
        '-ps', 'ASTER contributors',
        '-nsb', 'https://aster.invalid/sbom',
        '-V', 'Warning'
    )
    $sbomOut = & dotnet @sbomArgs 2>&1
    $sbomExit = $LASTEXITCODE
    if ($sbomOut) {
        $sbomOut | ForEach-Object { Write-Host (Format-SafePath -Text ([string]$_)) }
    }
    if ($sbomExit -ne 0) {
        throw "sbom-tool generate failed with exit code $sbomExit."
    }

    $manifestPath = Join-Path $artifactsDir (Join-Path '_manifest' (Join-Path 'spdx_2.2' 'manifest.spdx.json'))
    if (-not (Test-Path $manifestPath)) {
        throw "Expected SBOM manifest missing: ./artifacts/_manifest/spdx_2.2/manifest.spdx.json"
    }

    $manifestJson = Get-Content -Path $manifestPath -Raw | ConvertFrom-Json
    if ($manifestJson.spdxVersion -ne 'SPDX-2.2') {
        throw "Expected spdxVersion 'SPDX-2.2', got '$($manifestJson.spdxVersion)'."
    }

    $manifestFileHashes = @{}
    foreach ($f in $manifestJson.files) {
        $leaf = Split-Path $f.fileName -Leaf
        $shaEntry = @($f.checksums | Where-Object { $_.algorithm -eq 'SHA256' }) | Select-Object -First 1
        if (-not $shaEntry) {
            throw "SBOM file entry '$leaf' is missing a SHA256 checksum."
        }
        $manifestFileHashes[$leaf] = $shaEntry.checksumValue.ToLowerInvariant()
    }

    foreach ($pkg in $nupkgs) {
        if (-not $manifestFileHashes.ContainsKey($pkg.Name)) {
            throw "SBOM manifest is missing packed .nupkg '$($pkg.Name)'."
        }
        if ($manifestFileHashes[$pkg.Name] -ne $actualHashes[$pkg.Name]) {
            throw "SBOM SHA256 checksum mismatch for '$($pkg.Name)'."
        }
    }

    foreach ($spkg in $snupkgs) {
        if (-not $manifestFileHashes.ContainsKey($spkg.Name)) {
            throw "SBOM manifest is missing packed .snupkg '$($spkg.Name)'."
        }
        if ($manifestFileHashes[$spkg.Name] -ne $actualHashes[$spkg.Name]) {
            throw "SBOM SHA256 checksum mismatch for '$($spkg.Name)'."
        }
    }

    $expectedManifestCount = $nupkgs.Count + $snupkgs.Count
    if ($manifestFileHashes.Count -ne $expectedManifestCount) {
        throw "SBOM manifest contains unexpected non-src files (expected $expectedManifestCount, found $($manifestFileHashes.Count))."
    }

    Write-Host "SBOM verified: ./artifacts/_manifest/spdx_2.2/manifest.spdx.json ($($nupkgs.Count) .nupkg + $($snupkgs.Count) .snupkg, SPDX-2.2)."
}
finally {
    if ($buildListFile -and (Test-Path $buildListFile)) {
        Remove-Item -Path $buildListFile -Force -ErrorAction SilentlyContinue
    }
    Pop-Location
}
