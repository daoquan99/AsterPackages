#requires -Version 7.0
<#
.SYNOPSIS
    Stores per-commit performance baselines and compares BenchmarkDotNet + LoadHarness runs for regressions.

.DESCRIPTION
    Supports two actions:
    - Store: Archives BenchmarkDotNet summary.json (from eng/scripts/bench.ps1) and/or LoadHarness summary.json
      (from eng/scripts/load.ps1), plus environment metadata, under <BaselineDir>/<commit>/.
    - Compare: Compares a candidate run against a baseline run on the same machine.
      Regression rule (Phase 12 Wave B3):
      * Microbenchmarks (BDN, lower MeanNs is better): flags REGRESSION only when min-max ranges do NOT overlap
        (candidate.minMeanNs > baseline.maxMeanNs) AND median slowdown > MicroThresholdPct (default 5%).
      * LoadHarness (higher Msg/s is better): flags REGRESSION when a scenario fails/misses messages, OR when
        min-max Msg/s ranges do NOT overlap (candidate.maxMsgPerSec < baseline.minMsgPerSec) AND median throughput
        drop > LoadThresholdPct (default 10%).
      * Control guard: requires Baseline_StjDirect (when present, or always with -RequireControl) to stay within
        +/- ControlThresholdPct (default 20%) between runs; otherwise marks the entire comparison INVALID (exit 2)
        instead of pass/fail. Also marks INVALID if machine CPU/OS metadata mismatches (unless -AllowDifferentMachine).

    Exit codes (Compare):
      0 = PASS (valid comparison, 0 regressions)
      1 = REGRESSION (valid comparison, >= 1 regression or failed load scenario)
      2 = INVALID (noisy machine / control drift > threshold, machine mismatch, or invalid/unmatched inputs)

.EXAMPLE
    pwsh eng/scripts/perf-compare.ps1 -Action Store -InputPath artifacts/bench/run-7449669 -Commit 7449669

.EXAMPLE
    pwsh eng/scripts/perf-compare.ps1 -Action Compare -Baseline 7449669 -Candidate artifacts/bench/run-abc1234 -OutDir artifacts/perf-compare -RequireControl
#>
[CmdletBinding()]
param(
    [ValidateSet('Compare', 'Store')]
    [string] $Action = 'Compare',

    [string[]] $InputPath = @(),
    [string] $MicroPath,
    [string] $LoadPath,
    [string] $Commit,
    [string] $Label,

    [string] $Baseline,
    [string] $Candidate,
    [string] $MicroBaseline,
    [string] $MicroCandidate,
    [string] $LoadBaseline,
    [string] $LoadCandidate,

    [string] $BaselineDir,

    [ValidateRange(0.0, 1000.0)]
    [double] $MicroThresholdPct = 5.0,

    [ValidateRange(0.0, 1000.0)]
    [double] $LoadThresholdPct = 10.0,

    [ValidateRange(0.0, 1000.0)]
    [double] $ControlThresholdPct = 20.0,

    [string] $ControlBenchmark = 'Baseline_StjDirect',

    [switch] $RequireControl,
    [switch] $AllowDifferentMachine,

    [string] $OutDir,
    [string] $MarkdownPath,
    [string] $JsonPath,

    [ValidateSet('Both', 'Markdown', 'Json', 'None')]
    [string] $OutputFormat = 'Both'
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$inv = [System.Globalization.CultureInfo]::InvariantCulture
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..' '..')).Path
if ([string]::IsNullOrWhiteSpace($BaselineDir)) {
    $BaselineDir = Join-Path $repoRoot (Join-Path 'artifacts' 'perf-baselines')
}
elseif (-not [IO.Path]::IsPathRooted($BaselineDir)) {
    $BaselineDir = Join-Path $repoRoot $BaselineDir
}

function Get-OptionalProp {
    param(
        [object] $Obj,
        [string] $Name,
        [object] $Default = $null
    )
    if ($null -eq $Obj) { return $Default }
    $prop = $Obj.PSObject.Properties[$Name]
    if ($null -eq $prop) { return $Default }
    return $prop.Value
}

function Get-BaseMethodName {
    param([string] $MethodName)
    if ([string]::IsNullOrWhiteSpace($MethodName)) { return '' }
    $trimmed = $MethodName.Trim()
    $bracketIdx = $trimmed.IndexOf('[')
    if ($bracketIdx -ge 0) {
        $trimmed = $trimmed.Substring(0, $bracketIdx).TrimEnd()
    }
    $parenIdx = $trimmed.IndexOf('(')
    if ($parenIdx -ge 0) {
        $trimmed = $trimmed.Substring(0, $parenIdx).TrimEnd()
    }
    return $trimmed
}

function Format-DurationNs {
    param([double] $Ns)
    if ($Ns -ge 1000000000.0) { return [string]::Format($inv, '{0:F3} s', $Ns / 1000000000.0) }
    if ($Ns -ge 1000000.0) { return [string]::Format($inv, '{0:F3} ms', $Ns / 1000000.0) }
    if ($Ns -ge 1000.0) { return [string]::Format($inv, '{0:F2} us', $Ns / 1000.0) }
    return [string]::Format($inv, '{0:F2} ns', $Ns)
}

function Format-SignedPercent {
    param([double] $Pct)
    return [string]::Format($inv, '{0:+0.00;-0.00;0.00}%', $Pct)
}

function Parse-EnvironmentMd {
    param([string] $Path)
    $meta = [ordered]@{
        commit      = $null
        os          = $null
        cpu         = $null
        hybridCpu   = $null
        affinity    = $null
        ram         = $null
        powerPlan   = $null
        powerSource = $null
    }
    if (-not (Test-Path $Path -PathType Leaf)) {
        return $meta
    }

    foreach ($line in (Get-Content -Path $Path)) {
        if ($line -match '^\|\s*([^|]+?)\s*\|\s*([^|]+?)\s*\|$') {
            $key = $Matches[1].Trim()
            $val = $Matches[2].Trim()
            if ($key -eq 'Item' -or $key -match '^-+$') { continue }

            switch ($key) {
                'Commit' {
                    if ($val -match '`([^`]+)`') {
                        $meta.commit = $Matches[1].Trim()
                    }
                    else {
                        $meta.commit = ($val -replace '\s*\(.*$', '').Trim()
                    }
                }
                'OS' { $meta.os = $val }
                'CPU' { $meta.cpu = $val }
                'Hybrid CPU' { $meta.hybridCpu = $val }
                'Affinity' { $meta.affinity = $val }
                'RAM' { $meta.ram = $val }
                'Power plan' { $meta.powerPlan = $val }
                'Power source (AC/Battery)' { $meta.powerSource = $val }
            }
        }
    }
    return $meta
}

function Get-MachineInfoFromSummary {
    param(
        [object] $JsonObj,
        [string] $Kind,
        [string] $EnvMdPath,
        [string] $MetaJsonPath
    )

    $machine = [ordered]@{
        cpu         = $null
        os          = $null
        affinity    = $null
        powerSource = $null
        powerPlan   = $null
        ram         = $null
    }
    $commit = $null
    $label = $null

    if ($MetaJsonPath -and (Test-Path $MetaJsonPath -PathType Leaf)) {
        try {
            $metaObj = Get-Content -Path $MetaJsonPath -Raw | ConvertFrom-Json
            $commit = Get-OptionalProp $metaObj 'commit' $commit
            $label = Get-OptionalProp $metaObj 'label' $label
            $m = Get-OptionalProp $metaObj 'machine' $null
            if ($null -ne $m) {
                foreach ($k in @('cpu', 'os', 'affinity', 'powerSource', 'powerPlan', 'ram')) {
                    $v = Get-OptionalProp $m $k $null
                    if (-not [string]::IsNullOrWhiteSpace([string]$v)) { $machine[$k] = [string]$v }
                }
            }
        }
        catch {
            # Ignore malformed optional metadata.json
        }
    }

    if ($Kind -eq 'load' -and $null -ne $JsonObj) {
        $c = Get-OptionalProp $JsonObj 'commit' $null
        if (-not [string]::IsNullOrWhiteSpace([string]$c)) { $commit = [string]$c }
        $l = Get-OptionalProp $JsonObj 'label' $null
        if (-not [string]::IsNullOrWhiteSpace([string]$l)) { $label = [string]$l }
        $envObj = Get-OptionalProp $JsonObj 'environment' $null
        if ($null -ne $envObj) {
            foreach ($k in @('cpu', 'os', 'affinity', 'powerSource', 'powerPlan', 'ram')) {
                $v = Get-OptionalProp $envObj $k $null
                if (-not [string]::IsNullOrWhiteSpace([string]$v) -and [string]::IsNullOrWhiteSpace([string]$machine[$k])) {
                    $machine[$k] = [string]$v
                }
            }
        }
    }

    if ($EnvMdPath -and (Test-Path $EnvMdPath -PathType Leaf)) {
        $envParsed = Parse-EnvironmentMd -Path $EnvMdPath
        if (-not [string]::IsNullOrWhiteSpace([string]$envParsed.commit) -and [string]::IsNullOrWhiteSpace([string]$commit)) {
            $commit = [string]$envParsed.commit
        }
        foreach ($k in @('cpu', 'os', 'affinity', 'powerSource', 'powerPlan', 'ram')) {
            if (-not [string]::IsNullOrWhiteSpace([string]$envParsed[$k]) -and [string]::IsNullOrWhiteSpace([string]$machine[$k])) {
                $machine[$k] = [string]$envParsed[$k]
            }
        }
    }

    return [ordered]@{
        commit  = $commit
        label   = $label
        machine = $machine
    }
}

function Resolve-TargetLocation {
    param(
        [string] $Spec,
        [string] $StoreRoot
    )

    if ([string]::IsNullOrWhiteSpace($Spec)) {
        return $null
    }

    if (Test-Path $Spec) {
        return (Resolve-Path $Spec).Path
    }

    $repoRelative = Join-Path $repoRoot $Spec
    if (Test-Path $repoRelative) {
        return (Resolve-Path $repoRelative).Path
    }

    if (Test-Path $StoreRoot -PathType Container) {
        $exact = Join-Path $StoreRoot $Spec
        if (Test-Path $exact) {
            return (Resolve-Path $exact).Path
        }

        if ($Spec.Length -gt 7 -and $Spec -match '^[0-9a-fA-F]{8,40}$') {
            $short = $Spec.Substring(0, 7)
            $shortPath = Join-Path $StoreRoot $short
            if (Test-Path $shortPath) {
                return (Resolve-Path $shortPath).Path
            }
        }

        $prefixMatches = @(Get-ChildItem -Path $StoreRoot -Directory | Where-Object {
                $_.Name.StartsWith($Spec, [StringComparison]::OrdinalIgnoreCase) -or
                $Spec.StartsWith($_.Name, [StringComparison]::OrdinalIgnoreCase)
            })
        if ($prefixMatches.Count -eq 1) {
            return $prefixMatches[0].FullName
        }
    }

    throw "Could not resolve performance artifact or baseline commit '$Spec'."
}

function Detect-SummaryKind {
    param([object] $JsonObj)
    $hasRows = $null -ne $JsonObj.PSObject.Properties['rows']
    $hasSummaries = $null -ne $JsonObj.PSObject.Properties['summaries']
    if ($hasRows -and -not $hasSummaries) { return 'micro' }
    if ($hasSummaries -and -not $hasRows) { return 'load' }
    return 'unknown'
}

function Read-PerfBundle {
    param(
        [string] $TargetSpec,
        [string] $ExplicitMicro,
        [string] $ExplicitLoad,
        [string] $StoreRoot,
        [string] $RoleName
    )

    $bundle = [ordered]@{
        role        = $RoleName
        source      = $TargetSpec
        commit      = $null
        label       = $null
        machine     = [ordered]@{ cpu = $null; os = $null; affinity = $null; powerSource = $null; powerPlan = $null; ram = $null }
        microPath   = $null
        microEnvMd  = $null
        microRows   = @()
        microWarnings = @()
        loadPath    = $null
        loadSummaries = @()
        errors      = [System.Collections.Generic.List[string]]::new()
    }

    $metaPath = $null

    if (-not [string]::IsNullOrWhiteSpace($TargetSpec)) {
        $resolved = $null
        try {
            $resolved = Resolve-TargetLocation -Spec $TargetSpec -StoreRoot $StoreRoot
        }
        catch {
            $bundle.errors.Add("$RoleName target '$TargetSpec' not found: $($_.Exception.Message)")
            return $bundle
        }
        $bundle.source = $resolved

        if (Test-Path $resolved -PathType Leaf) {
            try {
                $parsed = Get-Content -Path $resolved -Raw | ConvertFrom-Json
                $kind = Detect-SummaryKind $parsed
                $parentDir = Split-Path -Parent $resolved
                $siblingEnv = Join-Path $parentDir 'environment.md'
                if ($kind -eq 'micro') {
                    $bundle.microPath = $resolved
                    if (Test-Path $siblingEnv -PathType Leaf) { $bundle.microEnvMd = $siblingEnv }
                }
                elseif ($kind -eq 'load') {
                    $bundle.loadPath = $resolved
                }
                else {
                    $bundle.errors.Add("$RoleName file '$resolved' is neither a BDN summary.json ('rows') nor a LoadHarness summary.json ('summaries').")
                }
            }
            catch {
                $bundle.errors.Add("Failed to parse $RoleName JSON '$resolved': $($_.Exception.Message)")
                return $bundle
            }
        }
        elseif (Test-Path $resolved -PathType Container) {
            $candMeta = Join-Path $resolved 'metadata.json'
            if (Test-Path $candMeta -PathType Leaf) { $metaPath = $candMeta }

            $microSub = Join-Path $resolved (Join-Path 'micro' 'summary.json')
            $microSubEnv = Join-Path $resolved (Join-Path 'micro' 'environment.md')
            $loadSub = Join-Path $resolved (Join-Path 'load' 'summary.json')
            $rootSummary = Join-Path $resolved 'summary.json'
            $rootEnv = Join-Path $resolved 'environment.md'

            if (Test-Path $microSub -PathType Leaf) {
                $bundle.microPath = $microSub
                if (Test-Path $microSubEnv -PathType Leaf) { $bundle.microEnvMd = $microSubEnv }
                elseif (Test-Path $rootEnv -PathType Leaf) { $bundle.microEnvMd = $rootEnv }
            }
            if (Test-Path $loadSub -PathType Leaf) {
                $bundle.loadPath = $loadSub
            }
            if ((Test-Path $rootSummary -PathType Leaf) -and (-not $bundle.microPath -or -not $bundle.loadPath)) {
                try {
                    $rootObj = Get-Content -Path $rootSummary -Raw | ConvertFrom-Json
                    $kind = Detect-SummaryKind $rootObj
                    if ($kind -eq 'micro' -and -not $bundle.microPath) {
                        $bundle.microPath = $rootSummary
                        if (Test-Path $rootEnv -PathType Leaf) { $bundle.microEnvMd = $rootEnv }
                    }
                    elseif ($kind -eq 'load' -and -not $bundle.loadPath) {
                        $bundle.loadPath = $rootSummary
                    }
                }
                catch {
                    $bundle.errors.Add("Failed to parse $RoleName JSON '$rootSummary': $($_.Exception.Message)")
                }
            }
        }
    }

    if (-not [string]::IsNullOrWhiteSpace($ExplicitMicro)) {
        try {
            $mResolved = Resolve-TargetLocation -Spec $ExplicitMicro -StoreRoot $StoreRoot
            if (Test-Path $mResolved -PathType Container) {
                $mSub = Join-Path $mResolved (Join-Path 'micro' 'summary.json')
                $mRoot = Join-Path $mResolved 'summary.json'
                $mResolved = if (Test-Path $mSub -PathType Leaf) { $mSub } else { $mRoot }
            }
            $bundle.microPath = $mResolved
            $mEnv = Join-Path (Split-Path -Parent $mResolved) 'environment.md'
            if (Test-Path $mEnv -PathType Leaf) { $bundle.microEnvMd = $mEnv }
        }
        catch {
            $bundle.errors.Add("$RoleName micro path '$ExplicitMicro' failed: $($_.Exception.Message)")
        }
    }

    if (-not [string]::IsNullOrWhiteSpace($ExplicitLoad)) {
        try {
            $lResolved = Resolve-TargetLocation -Spec $ExplicitLoad -StoreRoot $StoreRoot
            if (Test-Path $lResolved -PathType Container) {
                $lSub = Join-Path $lResolved (Join-Path 'load' 'summary.json')
                $lRoot = Join-Path $lResolved 'summary.json'
                $lResolved = if (Test-Path $lSub -PathType Leaf) { $lSub } else { $lRoot }
            }
            $bundle.loadPath = $lResolved
        }
        catch {
            $bundle.errors.Add("$RoleName load path '$ExplicitLoad' failed: $($_.Exception.Message)")
        }
    }

    $microObj = $null
    if ($bundle.microPath) {
        if (-not (Test-Path $bundle.microPath -PathType Leaf)) {
            $bundle.errors.Add("$RoleName micro summary not found at '$($bundle.microPath)'.")
        }
        else {
            try {
                $microObj = Get-Content -Path $bundle.microPath -Raw | ConvertFrom-Json
                if ((Detect-SummaryKind $microObj) -ne 'micro') {
                    $bundle.errors.Add("$RoleName micro file '$($bundle.microPath)' does not have BDN 'rows'.")
                }
                else {
                    $bundle.microRows = @($microObj.rows)
                    $w = Get-OptionalProp $microObj 'warnings' @()
                    $bundle.microWarnings = @($w)
                }
            }
            catch {
                $bundle.errors.Add("Failed to parse $RoleName micro JSON '$($bundle.microPath)': $($_.Exception.Message)")
            }
        }
    }

    $loadObj = $null
    if ($bundle.loadPath) {
        if (-not (Test-Path $bundle.loadPath -PathType Leaf)) {
            $bundle.errors.Add("$RoleName load summary not found at '$($bundle.loadPath)'.")
        }
        else {
            try {
                $loadObj = Get-Content -Path $bundle.loadPath -Raw | ConvertFrom-Json
                if ((Detect-SummaryKind $loadObj) -ne 'load') {
                    $bundle.errors.Add("$RoleName load file '$($bundle.loadPath)' does not have LoadHarness 'summaries'.")
                }
                else {
                    $bundle.loadSummaries = @($loadObj.summaries)
                }
            }
            catch {
                $bundle.errors.Add("Failed to parse $RoleName load JSON '$($bundle.loadPath)': $($_.Exception.Message)")
            }
        }
    }

    $info = Get-MachineInfoFromSummary -JsonObj $loadObj -Kind $(if ($loadObj) { 'load' } else { 'micro' }) -EnvMdPath $bundle.microEnvMd -MetaJsonPath $metaPath
    $bundle.commit = $info.commit
    $bundle.label = $info.label
    $bundle.machine = $info.machine

    if (-not $bundle.microPath -and -not $bundle.loadPath -and $bundle.errors.Count -eq 0) {
        $bundle.errors.Add("No BDN or LoadHarness summary.json found for $RoleName '$($bundle.source)'.")
    }

    return $bundle
}

function Invoke-StoreBaseline {
    $discoveredMicro = $null
    $discoveredMicroEnv = $null
    $discoveredLoad = $null
    $discoveredLoadMd = $null

    $inputs = [System.Collections.Generic.List[string]]::new()
    foreach ($p in $InputPath) {
        if (-not [string]::IsNullOrWhiteSpace($p)) { $inputs.Add($p) }
    }

    if ($MicroPath) {
        $mBundle = Read-PerfBundle -TargetSpec $null -ExplicitMicro $MicroPath -ExplicitLoad $null -StoreRoot $BaselineDir -RoleName 'micro'
        if ($mBundle.errors.Count -gt 0) {
            throw ($mBundle.errors -join '; ')
        }
        $discoveredMicro = $mBundle.microPath
        $discoveredMicroEnv = $mBundle.microEnvMd
    }

    if ($LoadPath) {
        $lBundle = Read-PerfBundle -TargetSpec $null -ExplicitMicro $null -ExplicitLoad $LoadPath -StoreRoot $BaselineDir -RoleName 'load'
        if ($lBundle.errors.Count -gt 0) {
            throw ($lBundle.errors -join '; ')
        }
        $discoveredLoad = $lBundle.loadPath
    }

    foreach ($item in $inputs) {
        $b = Read-PerfBundle -TargetSpec $item -ExplicitMicro $null -ExplicitLoad $null -StoreRoot $BaselineDir -RoleName 'input'
        if ($b.errors.Count -gt 0) {
            throw ($b.errors -join '; ')
        }
        if ($b.microPath) {
            $discoveredMicro = $b.microPath
            $discoveredMicroEnv = $b.microEnvMd
        }
        if ($b.loadPath) {
            $discoveredLoad = $b.loadPath
        }
    }

    if (-not $discoveredMicro -and -not $discoveredLoad) {
        throw "Store action requires -InputPath, -MicroPath, or -LoadPath pointing to valid summary.json artifacts."
    }

    $loadObj = if ($discoveredLoad) { Get-Content -Path $discoveredLoad -Raw | ConvertFrom-Json } else { $null }
    $envInfo = Get-MachineInfoFromSummary -JsonObj $loadObj -Kind $(if ($loadObj) { 'load' } else { 'micro' }) -EnvMdPath $discoveredMicroEnv -MetaJsonPath $null

    $resolvedCommit = $Commit
    if ([string]::IsNullOrWhiteSpace($resolvedCommit)) {
        $resolvedCommit = [string]$envInfo.commit
    }
    if ([string]::IsNullOrWhiteSpace($resolvedCommit)) {
        $gitSha = (& git -C $repoRoot rev-parse --short=7 HEAD 2>$null)
        if ($LASTEXITCODE -eq 0 -and -not [string]::IsNullOrWhiteSpace($gitSha)) {
            $resolvedCommit = $gitSha.Trim()
        }
    }
    if ([string]::IsNullOrWhiteSpace($resolvedCommit)) {
        throw "Could not determine commit SHA; pass -Commit explicitly."
    }
    $resolvedCommit = $resolvedCommit.Trim()
    if ($resolvedCommit -notmatch '^[A-Za-z0-9._-]+$') {
        throw "Invalid commit identifier '$resolvedCommit'."
    }
    $folderCommit = if (-not $Commit -and $resolvedCommit -match '^[0-9a-fA-F]{40}$') {
        $resolvedCommit.Substring(0, 7)
    }
    else {
        $resolvedCommit
    }

    $destRoot = Join-Path $BaselineDir $folderCommit
    New-Item -ItemType Directory -Force -Path $destRoot | Out-Null

    $existingMetaPath = Join-Path $destRoot 'metadata.json'
    $existingMeta = if (Test-Path $existingMetaPath -PathType Leaf) {
        Get-Content -Path $existingMetaPath -Raw | ConvertFrom-Json
    }
    else {
        $null
    }

    $hasMicro = [bool](Get-OptionalProp $existingMeta 'hasMicro' $false)
    $hasLoad = [bool](Get-OptionalProp $existingMeta 'hasLoad' $false)

    if ($discoveredMicro) {
        $microDestDir = Join-Path $destRoot 'micro'
        New-Item -ItemType Directory -Force -Path $microDestDir | Out-Null
        Copy-Item -Path $discoveredMicro -Destination (Join-Path $microDestDir 'summary.json') -Force
        if ($discoveredMicroEnv -and (Test-Path $discoveredMicroEnv -PathType Leaf)) {
            Copy-Item -Path $discoveredMicroEnv -Destination (Join-Path $microDestDir 'environment.md') -Force
        }
        $hasMicro = $true
    }

    if ($discoveredLoad) {
        $loadDestDir = Join-Path $destRoot 'load'
        New-Item -ItemType Directory -Force -Path $loadDestDir | Out-Null
        Copy-Item -Path $discoveredLoad -Destination (Join-Path $loadDestDir 'summary.json') -Force
        $loadParent = Split-Path -Parent $discoveredLoad
        $mdFiles = @(Get-ChildItem -Path $loadParent -Filter 'load-*.md' -File -ErrorAction SilentlyContinue)
        if ($mdFiles.Count -gt 0) {
            Copy-Item -Path $mdFiles[0].FullName -Destination (Join-Path $loadDestDir $mdFiles[0].Name) -Force
            $discoveredLoadMd = $mdFiles[0].Name
        }
        $hasLoad = $true
    }

    $mergedMachine = [ordered]@{
        cpu         = $envInfo.machine.cpu
        os          = $envInfo.machine.os
        affinity    = $envInfo.machine.affinity
        powerSource = $envInfo.machine.powerSource
        powerPlan   = $envInfo.machine.powerPlan
        ram         = $envInfo.machine.ram
    }
    if ($null -ne $existingMeta) {
        $prevM = Get-OptionalProp $existingMeta 'machine' $null
        if ($null -ne $prevM) {
            foreach ($k in @('cpu', 'os', 'affinity', 'powerSource', 'powerPlan', 'ram')) {
                if ([string]::IsNullOrWhiteSpace([string]$mergedMachine[$k])) {
                    $pv = Get-OptionalProp $prevM $k $null
                    if (-not [string]::IsNullOrWhiteSpace([string]$pv)) {
                        $mergedMachine[$k] = [string]$pv
                    }
                }
            }
        }
    }

    $metaPayload = [ordered]@{
        schemaVersion = 1
        commit        = $resolvedCommit
        folderKey     = $folderCommit
        label         = if ($Label) { $Label } else { $envInfo.label }
        storedAtUtc   = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ', $inv)
        hasMicro      = $hasMicro
        hasLoad       = $hasLoad
        loadReport    = $discoveredLoadMd
        machine       = $mergedMachine
    }
    Set-Content -Path $existingMetaPath -Value ($metaPayload | ConvertTo-Json -Depth 6) -Encoding utf8NoBOM

    $storeResult = [ordered]@{
        action      = 'Store'
        commit      = $resolvedCommit
        baselineDir = $destRoot
        hasMicro    = $hasMicro
        hasLoad     = $hasLoad
        machine     = $mergedMachine
    }

    if ($OutputFormat -eq 'Json') {
        [Console]::Out.WriteLine(($storeResult | ConvertTo-Json -Depth 6))
    }
    elseif ($OutputFormat -ne 'None') {
        Write-Host "Stored performance baseline for commit '$folderCommit' at $destRoot (micro=$hasMicro, load=$hasLoad)"
    }
    return 0
}

function Normalize-MachineField {
    param([string] $Value)
    if ([string]::IsNullOrWhiteSpace($Value)) { return $null }
    $v = $Value.Trim()
    if ($v -in @('unknown', 'n/a', 'Unknown', 'N/A')) { return $null }
    return $v
}

function Build-CompareMarkdown {
    param([object] $Report)

    $sb = [System.Text.StringBuilder]::new()
    $bLabel = if ($Report.baseline.commit) { $Report.baseline.commit } else { 'baseline' }
    $cLabel = if ($Report.candidate.commit) { $Report.candidate.commit } else { 'candidate' }

    [void]$sb.AppendLine("# Performance Comparison ($bLabel vs $cLabel)")
    [void]$sb.AppendLine()

    switch ($Report.status) {
        'PASS' {
            [void]$sb.AppendLine("**Status:** PASS (valid comparison; 0 regressions)")
        }
        'REGRESSION' {
            $regCount = $Report.summary.microRegressions + $Report.summary.loadRegressions + $Report.summary.loadFailures
            [void]$sb.AppendLine("**Status:** REGRESSION ($regCount regression(s)/failure(s) detected)")
        }
        'INVALID' {
            [void]$sb.AppendLine("**Status:** INVALID (do not treat as pass or fail)")
        }
    }
    [void]$sb.AppendLine()

    if (@($Report.invalidReasons).Count -gt 0) {
        [void]$sb.AppendLine("### Invalidity Reasons")
        [void]$sb.AppendLine()
        foreach ($r in $Report.invalidReasons) {
            [void]$sb.AppendLine("- $r")
        }
        [void]$sb.AppendLine()
    }

    if (@($Report.warnings).Count -gt 0) {
        [void]$sb.AppendLine("### Warnings")
        [void]$sb.AppendLine()
        foreach ($w in $Report.warnings) {
            [void]$sb.AppendLine("- $w")
        }
        [void]$sb.AppendLine()
    }

    [void]$sb.AppendLine("## Thresholds & Control Check")
    [void]$sb.AppendLine()
    [void]$sb.AppendLine([string]::Format($inv, "- **Thresholds:** Micro > ``{0:F1}%`` (non-overlapping min-max), Load > ``{1:F1}%`` (non-overlapping min-max), Control (``{2}``) within ``+/-{3:F1}%``", $Report.thresholds.microPercent, $Report.thresholds.loadPercent, $Report.controlCheck.benchmarkName, $Report.thresholds.controlPercent))
    if ($Report.controlCheck.status -eq 'NOT_PRESENT') {
        [void]$sb.AppendLine("- **Control (``$($Report.controlCheck.benchmarkName)``):** $($Report.controlCheck.status) — $($Report.controlCheck.details)")
    }
    else {
        [void]$sb.AppendLine([string]::Format($inv, "- **Control (``{0}``):** {1} — Baseline ``{2}`` vs Candidate ``{3}`` (delta ``{4}``)", $Report.controlCheck.benchmarkName, $Report.controlCheck.status, (Format-DurationNs $Report.controlCheck.baselineMedianNs), (Format-DurationNs $Report.controlCheck.candidateMedianNs), (Format-SignedPercent $Report.controlCheck.deltaPercent)))
    }
    [void]$sb.AppendLine()

    [void]$sb.AppendLine("## Environment")
    [void]$sb.AppendLine()
    [void]$sb.AppendLine("| Field | Baseline | Candidate |")
    [void]$sb.AppendLine("|---|---|---|")
    [void]$sb.AppendLine("| Commit | ``$($Report.baseline.commit ?? 'unknown')`` | ``$($Report.candidate.commit ?? 'unknown')`` |")
    [void]$sb.AppendLine("| CPU | $($Report.baseline.machine.cpu ?? 'unknown') | $($Report.candidate.machine.cpu ?? 'unknown') |")
    [void]$sb.AppendLine("| OS | $($Report.baseline.machine.os ?? 'unknown') | $($Report.candidate.machine.os ?? 'unknown') |")
    [void]$sb.AppendLine("| Affinity | $($Report.baseline.machine.affinity ?? 'unknown') | $($Report.candidate.machine.affinity ?? 'unknown') |")
    [void]$sb.AppendLine("| Power | $($Report.baseline.machine.powerSource ?? 'unknown') | $($Report.candidate.machine.powerSource ?? 'unknown') |")
    [void]$sb.AppendLine()

    if (@($Report.micro).Count -gt 0) {
        [void]$sb.AppendLine("## Microbenchmarks (BenchmarkDotNet)")
        [void]$sb.AppendLine()
        [void]$sb.AppendLine("| Benchmark | Baseline Median (Min-Max) | Candidate Median (Min-Max) | Delta % | Overlap? | Alloc (B -> C) | Verdict |")
        [void]$sb.AppendLine("|---|---:|---:|---:|:---:|---:|---|")
        foreach ($m in $Report.micro) {
            $bCell = "$(Format-DurationNs $m.baselineMedianNs) ($(Format-DurationNs $m.baselineMinNs) - $(Format-DurationNs $m.baselineMaxNs))"
            $cCell = "$(Format-DurationNs $m.candidateMedianNs) ($(Format-DurationNs $m.candidateMinNs) - $(Format-DurationNs $m.candidateMaxNs))"
            $overlapText = if ($m.rangesOverlap) { 'Yes' } else { 'No' }
            $allocCell = [string]::Format($inv, "{0:F0} B -> {1:F0} B", $m.baselineAllocBytes, $m.candidateAllocBytes)
            [void]$sb.AppendLine("| ``$($m.methodName)`` | $bCell | $cCell | $(Format-SignedPercent $m.medianDeltaPercent) | $overlapText | $allocCell | **$($m.verdict)** |")
        }
        [void]$sb.AppendLine()
    }

    if (@($Report.load).Count -gt 0) {
        [void]$sb.AppendLine("## Load Harness")
        [void]$sb.AppendLine()
        [void]$sb.AppendLine("| Scenario | Baseline Msg/s (Min-Max) | Candidate Msg/s (Min-Max) | Delta % | Overlap? | p50 ms (B -> C) | p99 ms (B -> C) | Verdict |")
        [void]$sb.AppendLine("|---|---:|---:|---:|:---:|---:|---:|---|")
        foreach ($l in $Report.load) {
            $bCell = [string]::Format($inv, "{0:F1} ({1:F1}-{2:F1})", $l.baselineMedianMsgPerSec, $l.baselineMinMsgPerSec, $l.baselineMaxMsgPerSec)
            $cCell = [string]::Format($inv, "{0:F1} ({1:F1}-{2:F1})", $l.candidateMedianMsgPerSec, $l.candidateMinMsgPerSec, $l.candidateMaxMsgPerSec)
            $overlapText = if ($l.rangesOverlap) { 'Yes' } else { 'No' }
            $p50Cell = [string]::Format($inv, "{0:F2} -> {1:F2}", $l.baselineMedianP50Ms, $l.candidateMedianP50Ms)
            $p99Cell = [string]::Format($inv, "{0:F2} -> {1:F2}", $l.baselineMedianP99Ms, $l.candidateMedianP99Ms)
            [void]$sb.AppendLine("| ``$($l.scenario)`` | $bCell | $cCell | $(Format-SignedPercent $l.medianDeltaPercent) | $overlapText | $p50Cell | $p99Cell | **$($l.verdict)** |")
        }
        [void]$sb.AppendLine()
    }

    if (@($Report.unmatched.newInCandidate).Count -gt 0 -or @($Report.unmatched.missingFromCandidate).Count -gt 0) {
        [void]$sb.AppendLine("## Unmatched Entries")
        [void]$sb.AppendLine()
        if (@($Report.unmatched.newInCandidate).Count -gt 0) {
            $newItems = ($Report.unmatched.newInCandidate | ForEach-Object { '`' + $_ + '`' }) -join ', '
            [void]$sb.AppendLine("- **New in candidate:** $newItems")
        }
        if (@($Report.unmatched.missingFromCandidate).Count -gt 0) {
            $missingItems = ($Report.unmatched.missingFromCandidate | ForEach-Object { '`' + $_ + '`' }) -join ', '
            [void]$sb.AppendLine("- **Missing from candidate:** $missingItems")
        }
        [void]$sb.AppendLine()
    }

    return $sb.ToString().TrimEnd()
}

function Invoke-ComparePerf {
    if ([string]::IsNullOrWhiteSpace($Baseline) -and [string]::IsNullOrWhiteSpace($MicroBaseline) -and [string]::IsNullOrWhiteSpace($LoadBaseline)) {
        throw "Compare action requires -Baseline (or -MicroBaseline / -LoadBaseline)."
    }
    if ([string]::IsNullOrWhiteSpace($Candidate) -and [string]::IsNullOrWhiteSpace($MicroCandidate) -and [string]::IsNullOrWhiteSpace($LoadCandidate)) {
        throw "Compare action requires -Candidate (or -MicroCandidate / -LoadCandidate)."
    }

    $baseBundle = Read-PerfBundle -TargetSpec $Baseline -ExplicitMicro $MicroBaseline -ExplicitLoad $LoadBaseline -StoreRoot $BaselineDir -RoleName 'Baseline'
    $candBundle = Read-PerfBundle -TargetSpec $Candidate -ExplicitMicro $MicroCandidate -ExplicitLoad $LoadCandidate -StoreRoot $BaselineDir -RoleName 'Candidate'

    $invalidReasons = [System.Collections.Generic.List[string]]::new()
    $warnings = [System.Collections.Generic.List[string]]::new()

    foreach ($e in $baseBundle.errors) { $invalidReasons.Add($e) }
    foreach ($e in $candBundle.errors) { $invalidReasons.Add($e) }

    # Machine consistency check
    $bCpu = Normalize-MachineField $baseBundle.machine.cpu
    $cCpu = Normalize-MachineField $candBundle.machine.cpu
    $bOs = Normalize-MachineField $baseBundle.machine.os
    $cOs = Normalize-MachineField $candBundle.machine.os

    if (-not $AllowDifferentMachine) {
        if ($bCpu -and $cCpu -and ($bCpu -ne $cCpu)) {
            $invalidReasons.Add("Machine CPU mismatch: baseline='$bCpu' vs candidate='$cCpu'. Compare only runs on the same machine (or pass -AllowDifferentMachine).")
        }
        if ($bOs -and $cOs -and ($bOs -ne $cOs)) {
            $invalidReasons.Add("Machine OS mismatch: baseline='$bOs' vs candidate='$cOs'. Compare only runs on the same machine (or pass -AllowDifferentMachine).")
        }
    }

    $bPow = Normalize-MachineField $baseBundle.machine.powerSource
    $cPow = Normalize-MachineField $candBundle.machine.powerSource
    if ($bPow -and $bPow -match 'Battery') { $warnings.Add("Baseline ran on battery power ('$bPow').") }
    if ($cPow -and $cPow -match 'Battery') { $warnings.Add("Candidate ran on battery power ('$cPow').") }

    $bAff = Normalize-MachineField $baseBundle.machine.affinity
    $cAff = Normalize-MachineField $candBundle.machine.affinity
    if ($bAff -and $cAff -and ($bAff -ne $cAff)) {
        $warnings.Add("CPU affinity changed between runs: baseline='$bAff' vs candidate='$cAff'.")
    }

    foreach ($w in $baseBundle.microWarnings) { $warnings.Add("Baseline micro warning: $w") }
    foreach ($w in $candBundle.microWarnings) { $warnings.Add("Candidate micro warning: $w") }

    # Build lookup maps for micro rows
    $baseMicroByKey = [ordered]@{}
    foreach ($r in $baseBundle.microRows) {
        $k = [string](Get-OptionalProp $r 'fullName' (Get-OptionalProp $r 'methodName' ''))
        if (-not [string]::IsNullOrWhiteSpace($k)) { $baseMicroByKey[$k] = $r }
    }
    $candMicroByKey = [ordered]@{}
    foreach ($r in $candBundle.microRows) {
        $k = [string](Get-OptionalProp $r 'fullName' (Get-OptionalProp $r 'methodName' ''))
        if (-not [string]::IsNullOrWhiteSpace($k)) { $candMicroByKey[$k] = $r }
    }

    # Control benchmark check (Baseline_StjDirect)
    $baseControls = @($baseBundle.microRows | Where-Object { (Get-BaseMethodName ([string](Get-OptionalProp $_ 'methodName' ''))) -eq $ControlBenchmark })
    $candControls = @($candBundle.microRows | Where-Object { (Get-BaseMethodName ([string](Get-OptionalProp $_ 'methodName' ''))) -eq $ControlBenchmark })

    $controlCheck = [ordered]@{
        benchmarkName     = $ControlBenchmark
        status            = 'NOT_PRESENT'
        baselineMedianNs  = 0.0
        candidateMedianNs = 0.0
        deltaPercent      = 0.0
        thresholdPercent  = $ControlThresholdPct
        withinThreshold   = $null
        details           = "Control benchmark '$ControlBenchmark' was not present in either run."
    }

    if ($baseControls.Count -gt 0 -and $candControls.Count -eq 0) {
        $controlCheck.status = 'INVALID'
        $controlCheck.withinThreshold = $false
        $controlCheck.details = "Control '$ControlBenchmark' was present in baseline but missing in candidate."
        $invalidReasons.Add($controlCheck.details)
    }
    elseif ($baseControls.Count -eq 0 -and $candControls.Count -gt 0) {
        $controlCheck.status = 'INVALID'
        $controlCheck.withinThreshold = $false
        $controlCheck.details = "Control '$ControlBenchmark' was present in candidate but missing in baseline."
        $invalidReasons.Add($controlCheck.details)
    }
    elseif ($baseControls.Count -eq 0 -and $candControls.Count -eq 0) {
        if ($RequireControl) {
            $controlCheck.status = 'NOT_PRESENT'
            $controlCheck.withinThreshold = $false
            $controlCheck.details = "Required control '$ControlBenchmark' was not found in baseline or candidate."
            $invalidReasons.Add($controlCheck.details)
        }
        elseif ($baseBundle.microRows.Count -gt 0 -or $candBundle.microRows.Count -gt 0) {
            $warnings.Add("Control benchmark '$ControlBenchmark' not present in micro results; noisy-machine gate not evaluated.")
        }
    }
    else {
        $worstAbsDelta = -1.0
        $worstControlInfo = $null
        $matchedControlPairs = 0

        foreach ($bc in $baseControls) {
            $bKey = [string](Get-OptionalProp $bc 'fullName' (Get-OptionalProp $bc 'methodName' ''))
            $cc = $candControls | Where-Object { ([string](Get-OptionalProp $_ 'fullName' (Get-OptionalProp $_ 'methodName' ''))) -eq $bKey } | Select-Object -First 1
            if ($null -eq $cc -and $baseControls.Count -eq 1 -and $candControls.Count -eq 1) {
                $cc = $candControls[0]
            }
            if ($null -eq $cc) { continue }
            $matchedControlPairs++

            $bCtrlMed = [double]$bc.medianMeanNs
            $cCtrlMed = [double]$cc.medianMeanNs
            $ctrlDelta = if ($bCtrlMed -gt 0.0) { (($cCtrlMed - $bCtrlMed) / $bCtrlMed) * 100.0 } else { 0.0 }
            $absDelta = [Math]::Abs($ctrlDelta)

            if ($absDelta -gt $worstAbsDelta) {
                $worstAbsDelta = $absDelta
                $worstControlInfo = [ordered]@{
                    bMed     = $bCtrlMed
                    cMed     = $cCtrlMed
                    delta    = $ctrlDelta
                    absDelta = $absDelta
                }
            }
        }

        if ($matchedControlPairs -eq 0 -or $null -eq $worstControlInfo) {
            $controlCheck.status = 'INVALID'
            $controlCheck.withinThreshold = $false
            $controlCheck.details = "Control '$ControlBenchmark' entries could not be matched between baseline and candidate."
            $invalidReasons.Add($controlCheck.details)
        }
        else {
            $controlCheck.baselineMedianNs = $worstControlInfo.bMed
            $controlCheck.candidateMedianNs = $worstControlInfo.cMed
            $controlCheck.deltaPercent = [Math]::Round($worstControlInfo.delta, 4)

            if ($worstControlInfo.bMed -le 0.0 -or $worstControlInfo.absDelta -gt $ControlThresholdPct) {
                $controlCheck.status = 'INVALID'
                $controlCheck.withinThreshold = $false
                $controlCheck.details = [string]::Format(
                    $inv,
                    "Noisy machine detected: '{0}' shifted by {1} (outside +/-{2:F1}% threshold).",
                    $ControlBenchmark, (Format-SignedPercent $worstControlInfo.delta), $ControlThresholdPct)
                $invalidReasons.Add($controlCheck.details)
            }
            else {
                $controlCheck.status = 'PASS'
                $controlCheck.withinThreshold = $true
                $controlCheck.details = [string]::Format(
                    $inv,
                    "Control '{0}' within +/-{1:F1}% threshold ({2}).",
                    $ControlBenchmark, $ControlThresholdPct, (Format-SignedPercent $worstControlInfo.delta))
            }
        }
    }

    # Compare Micro rows
    $microResults = [System.Collections.Generic.List[object]]::new()
    $newInCandidate = [System.Collections.Generic.List[string]]::new()
    $missingFromCandidate = [System.Collections.Generic.List[string]]::new()

    $microRegressions = 0
    $microImprovements = 0
    $microUnchanged = 0

    foreach ($k in $baseMicroByKey.Keys) {
        if (-not $candMicroByKey.Contains($k)) {
            $missingFromCandidate.Add($k)
            continue
        }

        $b = $baseMicroByKey[$k]
        $c = $candMicroByKey[$k]

        $bMed = [double]$b.medianMeanNs
        $bMin = [double]$b.minMeanNs
        $bMax = [double]$b.maxMeanNs
        $cMed = [double]$c.medianMeanNs
        $cMin = [double]$c.minMeanNs
        $cMax = [double]$c.maxMeanNs

        $rangesOverlap = ($bMin -le $cMax) -and ($cMin -le $bMax)
        $deltaNs = $cMed - $bMed
        $deltaPct = if ($bMed -gt 0.0) { ($deltaNs / $bMed) * 100.0 } else { 0.0 }
        $methodDisplay = [string](Get-OptionalProp $b 'methodName' $k)
        $isControl = (Get-BaseMethodName $methodDisplay) -eq $ControlBenchmark

        $verdict = 'PASS'
        if ($isControl) {
            $verdict = if ($controlCheck.status -eq 'INVALID') { 'CONTROL_INVALID' } else { 'CONTROL_PASS' }
        }
        elseif ($invalidReasons.Count -gt 0 -and $controlCheck.status -eq 'INVALID') {
            $verdict = 'INVALID'
        }
        elseif ((-not $rangesOverlap) -and ($cMin -gt $bMax) -and ($deltaPct -gt $MicroThresholdPct)) {
            $verdict = 'REGRESSION'
            $microRegressions++
        }
        elseif ((-not $rangesOverlap) -and ($cMax -lt $bMin) -and ((-$deltaPct) -gt $MicroThresholdPct)) {
            $verdict = 'IMPROVED'
            $microImprovements++
        }
        elseif ($rangesOverlap) {
            $verdict = 'OVERLAPPING'
            $microUnchanged++
        }
        else {
            $verdict = 'PASS'
            $microUnchanged++
        }

        $microResults.Add([ordered]@{
            fullName            = $k
            className           = [string](Get-OptionalProp $b 'className' '')
            methodName          = $methodDisplay
            isControl           = $isControl
            baselineMedianNs    = $bMed
            baselineMinNs       = $bMin
            baselineMaxNs       = $bMax
            baselineAllocBytes  = [double](Get-OptionalProp $b 'medianAllocatedBytes' 0.0)
            candidateMedianNs   = $cMed
            candidateMinNs      = $cMin
            candidateMaxNs      = $cMax
            candidateAllocBytes = [double](Get-OptionalProp $c 'medianAllocatedBytes' 0.0)
            medianDeltaNs       = [Math]::Round($deltaNs, 4)
            medianDeltaPercent  = [Math]::Round($deltaPct, 4)
            rangesOverlap       = $rangesOverlap
            verdict             = $verdict
        })
    }

    foreach ($k in $candMicroByKey.Keys) {
        if (-not $baseMicroByKey.Contains($k)) {
            $newInCandidate.Add($k)
        }
    }

    # Compare Load scenarios
    $baseLoadByScenario = [ordered]@{}
    foreach ($s in $baseBundle.loadSummaries) {
        $sc = [string](Get-OptionalProp $s 'scenario' '')
        if (-not [string]::IsNullOrWhiteSpace($sc)) { $baseLoadByScenario[$sc] = $s }
    }
    $candLoadByScenario = [ordered]@{}
    foreach ($s in $candBundle.loadSummaries) {
        $sc = [string](Get-OptionalProp $s 'scenario' '')
        if (-not [string]::IsNullOrWhiteSpace($sc)) { $candLoadByScenario[$sc] = $s }
    }

    $loadResults = [System.Collections.Generic.List[object]]::new()
    $loadRegressions = 0
    $loadFailures = 0
    $loadImprovements = 0
    $loadUnchanged = 0

    foreach ($sc in $baseLoadByScenario.Keys) {
        if (-not $candLoadByScenario.Contains($sc)) {
            $missingFromCandidate.Add($sc)
            continue
        }

        $b = $baseLoadByScenario[$sc]
        $c = $candLoadByScenario[$sc]

        $bStatus = [string](Get-OptionalProp $b 'status' 'UNKNOWN')
        $cStatus = [string](Get-OptionalProp $c 'status' 'UNKNOWN')
        $cMissing = [int64](Get-OptionalProp $c 'totalMissing' 0)

        $bMed = [double]$b.medianMsgPerSec
        $bMin = [double]$b.minMsgPerSec
        $bMax = [double]$b.maxMsgPerSec
        $cMed = [double]$c.medianMsgPerSec
        $cMin = [double]$c.minMsgPerSec
        $cMax = [double]$c.maxMsgPerSec

        $rangesOverlap = ($bMin -le $cMax) -and ($cMin -le $bMax)
        $deltaTps = $cMed - $bMed
        $deltaPct = if ($bMed -gt 0.0) { ($deltaTps / $bMed) * 100.0 } else { 0.0 }
        $slowdownPct = -$deltaPct

        $verdict = 'PASS'
        if ($cStatus -eq 'FAILED' -or $cMissing -gt 0) {
            $verdict = 'FAILED'
            $loadFailures++
        }
        elseif ($invalidReasons.Count -gt 0 -and $controlCheck.status -eq 'INVALID') {
            $verdict = 'INVALID'
        }
        elseif ((-not $rangesOverlap) -and ($cMax -lt $bMin) -and ($slowdownPct -gt $LoadThresholdPct)) {
            $verdict = 'REGRESSION'
            $loadRegressions++
        }
        elseif ((-not $rangesOverlap) -and ($cMin -gt $bMax) -and ($deltaPct -gt $LoadThresholdPct)) {
            $verdict = 'IMPROVED'
            $loadImprovements++
        }
        elseif ($rangesOverlap) {
            $verdict = 'OVERLAPPING'
            $loadUnchanged++
        }
        else {
            $verdict = 'PASS'
            $loadUnchanged++
        }

        $loadResults.Add([ordered]@{
            scenario                  = $sc
            baselineStatus            = $bStatus
            candidateStatus           = $cStatus
            baselineMedianMsgPerSec   = $bMed
            baselineMinMsgPerSec      = $bMin
            baselineMaxMsgPerSec      = $bMax
            candidateMedianMsgPerSec  = $cMed
            candidateMinMsgPerSec     = $cMin
            candidateMaxMsgPerSec     = $cMax
            medianDeltaMsgPerSec      = [Math]::Round($deltaTps, 4)
            medianDeltaPercent        = [Math]::Round($deltaPct, 4)
            slowdownPercent           = [Math]::Round($slowdownPct, 4)
            rangesOverlap             = $rangesOverlap
            baselineMedianP50Ms       = [double](Get-OptionalProp $b 'medianP50Ms' 0.0)
            candidateMedianP50Ms      = [double](Get-OptionalProp $c 'medianP50Ms' 0.0)
            baselineMedianP99Ms       = [double](Get-OptionalProp $b 'medianP99Ms' 0.0)
            candidateMedianP99Ms      = [double](Get-OptionalProp $c 'medianP99Ms' 0.0)
            verdict                   = $verdict
        })
    }

    foreach ($sc in $candLoadByScenario.Keys) {
        if (-not $baseLoadByScenario.Contains($sc)) {
            $newInCandidate.Add($sc)
        }
    }

    if ($microResults.Count -eq 0 -and $loadResults.Count -eq 0 -and $invalidReasons.Count -eq 0) {
        $invalidReasons.Add("No matching benchmarks or load scenarios found between baseline and candidate.")
    }

    $overallStatus = 'PASS'
    $isValid = $true
    $exitCode = 0

    if ($invalidReasons.Count -gt 0) {
        $overallStatus = 'INVALID'
        $isValid = $false
        $exitCode = 2
    }
    elseif (($microRegressions + $loadRegressions + $loadFailures) -gt 0) {
        $overallStatus = 'REGRESSION'
        $exitCode = 1
    }

    $report = [ordered]@{
        schemaVersion  = 1
        generatedAtUtc = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ', $inv)
        status         = $overallStatus
        valid          = $isValid
        invalidReasons = @($invalidReasons)
        warnings       = @($warnings)
        baseline       = [ordered]@{
            commit  = $baseBundle.commit
            label   = $baseBundle.label
            source  = $baseBundle.source
            machine = $baseBundle.machine
        }
        candidate      = [ordered]@{
            commit  = $candBundle.commit
            label   = $candBundle.label
            source  = $candBundle.source
            machine = $candBundle.machine
        }
        thresholds     = [ordered]@{
            microPercent   = $MicroThresholdPct
            loadPercent    = $LoadThresholdPct
            controlPercent = $ControlThresholdPct
        }
        controlCheck   = $controlCheck
        summary        = [ordered]@{
            microTotal                  = $microResults.Count
            microRegressions            = $microRegressions
            microImprovements           = $microImprovements
            microUnchangedOrOverlapping = $microUnchanged
            loadTotal                   = $loadResults.Count
            loadRegressions             = $loadRegressions
            loadFailures                = $loadFailures
            loadImprovements            = $loadImprovements
            loadUnchangedOrOverlapping  = $loadUnchanged
        }
        micro          = @($microResults)
        load           = @($loadResults)
        unmatched      = [ordered]@{
            newInCandidate       = @($newInCandidate)
            missingFromCandidate = @($missingFromCandidate)
        }
    }

    $markdownText = Build-CompareMarkdown -Report $report
    $jsonText = $report | ConvertTo-Json -Depth 8

    if (-not [string]::IsNullOrWhiteSpace($OutDir)) {
        New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
        if ([string]::IsNullOrWhiteSpace($MarkdownPath)) {
            $MarkdownPath = Join-Path $OutDir 'perf-compare.md'
        }
        if ([string]::IsNullOrWhiteSpace($JsonPath)) {
            $JsonPath = Join-Path $OutDir 'perf-compare.json'
        }
    }

    if (-not [string]::IsNullOrWhiteSpace($MarkdownPath)) {
        $mdParent = Split-Path -Parent $MarkdownPath
        if ($mdParent) { New-Item -ItemType Directory -Force -Path $mdParent | Out-Null }
        Set-Content -Path $MarkdownPath -Value $markdownText -Encoding utf8NoBOM
    }

    if (-not [string]::IsNullOrWhiteSpace($JsonPath)) {
        $jsonParent = Split-Path -Parent $JsonPath
        if ($jsonParent) { New-Item -ItemType Directory -Force -Path $jsonParent | Out-Null }
        Set-Content -Path $JsonPath -Value $jsonText -Encoding utf8NoBOM
    }

    switch ($OutputFormat) {
        'Json' {
            [Console]::Out.WriteLine($jsonText)
        }
        'Markdown' {
            [Console]::Out.WriteLine($markdownText)
        }
        'Both' {
            [Console]::Out.WriteLine($markdownText)
            [Console]::Out.WriteLine("")
            [Console]::Out.WriteLine("## JSON")
            [Console]::Out.WriteLine('```json')
            [Console]::Out.WriteLine($jsonText)
            [Console]::Out.WriteLine('```')
        }
        'None' { }
    }

    return $exitCode
}

if ($Action -eq 'Store') {
    $code = Invoke-StoreBaseline
    exit $code
}
else {
    $code = Invoke-ComparePerf
    exit $code
}
