<#
.SYNOPSIS
    Runs an ASTER BenchmarkDotNet project and records a reproducible Environment section (tech-design-p6-p9 §R1.12, §6.7, ADR-030 R30-9).

.DESCRIPTION
    Builds and runs tests/Benchmarks/<Project> in Release for net10.0 with an explicit BenchmarkDotNet job, writes the raw
    BenchmarkDotNet artifacts (*-report-full.json, *-report-github.md, ...) to artifacts/bench/<Label>-<sha>/ and an
    environment.md next to them (commit SHA, dirty flag, dotnet --info, OS, CPU, RAM, hybrid CPU, affinity mask, power plan,
    AC/battery power source, job, exact command).
    When -Repeat N > 1, runs N separate processes per matched benchmark class in deterministic shuffled order (-Seed),
    aggregates median and min-max values into summary.md / summary.json, and emits a warning (without failing) if
    Baseline_StjDirect drifts > 20% across repeats.
    The SDK is pinned by global.json because the script always runs dotnet from the repository root.

    Reporting rule (§R1.12): only call a result "faster" when the Mean +/- Error intervals do not overlap.

.PARAMETER Project
    Benchmark project folder under tests/Benchmarks (Aster.Benchmarks, Aster.Benchmarks.Comparison, Aster.Benchmarks.Frameworks, or Aster.Benchmarks.Messaging).

.PARAMETER Job
    BenchmarkDotNet job: 'default' for reports, 'short' for quick local checks, 'dry' for CI smoke.

.PARAMETER Filter
    BenchmarkDotNet --filter glob.

.PARAMETER Label
    Output folder prefix, e.g. 'baseline' (W0) or 'run'.

.PARAMETER Affinity
    CPU affinity mode: 'auto' (default: pin to P-core mask on hybrid CPUs, else none), 'none', or a non-zero hex mask (e.g. '0xFFF').

.PARAMETER Repeat
    Number of separate process runs per matched benchmark class (default: 1). When > 1, runs in deterministic shuffled order (ADR-030 R30-9).

.PARAMETER Seed
    Fixed PRNG seed used when shuffling class/run order for -Repeat > 1 (default: 20261203).

.PARAMETER CopyTo
    Optional repository-relative folder to copy the Markdown and JSON reports plus environment.md into
    (for example docs/benchmarks/baseline-{sha}). Logs are never copied.

.EXAMPLE
    pwsh eng/scripts/bench.ps1 -Project Aster.Benchmarks -Job default -Label baseline -CopyTo docs/benchmarks/baseline-{sha}
#>
[CmdletBinding(SupportsShouldProcess)]
param(
    [ValidateSet('Aster.Benchmarks', 'Aster.Benchmarks.Comparison', 'Aster.Benchmarks.Frameworks', 'Aster.Benchmarks.Messaging')]
    [string] $Project = 'Aster.Benchmarks',

    [ValidateSet('default', 'short', 'dry')]
    [string] $Job = 'default',

    [ValidatePattern('^[A-Za-z0-9_.*?:-]+$')]
    [string] $Filter = '*',

    [ValidatePattern('^[a-z0-9][a-z0-9-]*$')]
    [string] $Label = 'run',

    [ValidatePattern('^(auto|none|(0[xX])?[0-9a-fA-F]+)$')]
    [string] $Affinity = 'auto',

    [ValidateRange(1, 100)]
    [int] $Repeat = 1,

    [int] $Seed = 20261203,

    [string] $CopyTo
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

function Test-BdnOutputValid {
    param(
        [string] $Dir,
        [string] $LogPath
    )

    if (-not (Test-Path $LogPath) -or [string]::IsNullOrWhiteSpace((Get-Content -Path $LogPath -Raw))) {
        return 3
    }

    if (Select-String -Path $LogPath -Pattern 'Benchmarks with issues:|// Build Error|has failed to build|Benchmark parity/fairness check failed|Unhandled exception|No benchmarks were found|There are no benchmarks found|No matching benchmarks' -Quiet) {
        return 2
    }

    $fullJsonReports = @(Get-ChildItem -Path $Dir -Recurse -Filter '*-report-full.json')
    if ($fullJsonReports.Count -eq 0) {
        return 3
    }

    foreach ($reportFile in $fullJsonReports) {
        $rawReport = Get-Content -Path $reportFile.FullName -Raw
        if ([string]::IsNullOrWhiteSpace($rawReport)) {
            return 4
        }

        $parsedReport = $rawReport | ConvertFrom-Json
        $benchCount = if ($null -ne $parsedReport -and $null -ne $parsedReport.Benchmarks) { @($parsedReport.Benchmarks).Count } else { 0 }
        if ($benchCount -eq 0) {
            return 4
        }
    }

    $markdownReports = @(Get-ChildItem -Path $Dir -Recurse -Filter '*-report-github.md')
    foreach ($mdFile in $markdownReports) {
        if ([string]::IsNullOrWhiteSpace((Get-Content -Path $mdFile.FullName -Raw))) {
            return 4
        }
    }

    return 0
}

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..' '..')).Path
Push-Location $repoRoot
try {
    $sha = (git rev-parse --short=7 HEAD).Trim()
    $fullSha = (git rev-parse HEAD).Trim()
    $dirty = [bool](git status --porcelain -- src tests/Benchmarks eng/scripts/bench.ps1 eng/Aster.BenchTools)

    $globalJsonPath = Join-Path $repoRoot 'global.json'
    if (-not (Test-Path $globalJsonPath)) {
        throw "Expected global.json at repository root: $globalJsonPath"
    }
    $pinnedSdk = (Get-Content $globalJsonPath -Raw | ConvertFrom-Json).sdk.version

    $benchToolsProj = Join-Path $repoRoot (Join-Path 'eng' (Join-Path 'Aster.BenchTools' 'Aster.BenchTools.csproj'))
    $benchToolsDll = Join-Path $repoRoot (Join-Path 'eng' (Join-Path 'Aster.BenchTools' (Join-Path 'bin' (Join-Path 'Release' (Join-Path 'net10.0' 'Aster.BenchTools.dll')))))
    & dotnet build $benchToolsProj -c Release --nologo -v q
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to build $benchToolsProj (exit code $LASTEXITCODE)."
    }

    $topoJson = (& dotnet $benchToolsDll affinity --resolve $Affinity --json) -join "`n"
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to resolve CPU topology/affinity via Aster.BenchTools."
    }
    $topo = $topoJson | ConvertFrom-Json

    $groupNote = if ($topo.isGroup0Only) {
        " (group 0 only: $($topo.totalLogicalCount)/$($topo.systemLogicalCount) logical CPUs across $($topo.groupCount) groups)"
    }
    else {
        ''
    }

    $hybridSummary = if ($topo.isHybrid) {
        "yes ($($topo.pCorePhysicalCount)P/$($topo.pCoreLogicalCount)T P-mask $($topo.pCoreHexMask), $($topo.eCorePhysicalCount)E/$($topo.eCoreLogicalCount)T E-mask $($topo.eCoreHexMask))$groupNote"
    }
    else {
        "no ($($topo.totalLogicalCount) logical CPUs, mask $($topo.allHexMask))$groupNote"
    }

    $affinitySummary = if ($topo.applied) {
        if ($null -ne $topo.bdnAffinityArg) {
            "$($topo.mode) -> $($topo.hexMask) (BDN --affinity $($topo.bdnAffinityArg); $($topo.reason))"
        }
        else {
            Write-Warning "Resolved affinity mask $($topo.hexMask) exceeds BenchmarkDotNet's 31-bit Int32 --affinity limit; running without --affinity."
            "$($topo.mode) -> $($topo.hexMask) (skipped for BDN: > Int32.MaxValue)"
        }
    }
    else {
        "$($topo.mode) -> none ($($topo.reason))"
    }

    $affinityCliArgs = @()
    if ($topo.applied -and $null -ne $topo.bdnAffinityArg) {
        $affinityCliArgs = @('--affinity', "$($topo.bdnAffinityArg)")
    }

    $powerSource = [string]$topo.powerSource
    $outDir = Join-Path $repoRoot (Join-Path 'artifacts' (Join-Path 'bench' "$Label-$sha"))
    $projectPath = Join-Path $repoRoot (Join-Path 'tests' (Join-Path 'Benchmarks' $Project))
    $projectCsproj = Join-Path $projectPath "$Project.csproj"
    $projectDll = Join-Path $projectPath (Join-Path 'bin' (Join-Path 'Release' (Join-Path 'net10.0' "$Project.dll")))

    $baseBdnArgs = @(
        '--job', $Job, '--filter', $Filter, '--exporters', 'fulljson'
    ) + $affinityCliArgs

    $commandLine = ('dotnet run -c Release -f net10.0 --project ' + $projectPath + ' -- ' + (($baseBdnArgs + @('--artifacts', $outDir)) -join ' ')).Replace($repoRoot, '.')

    # --- Environment (captured before the run so a failed run still documents the machine) ---
    $sdkVersion = (dotnet --version).Trim()
    # Scrub absolute paths (repo root, user profile) so committed reports never leak local usernames.
    $dotnetInfo = ((dotnet --info) -join "`n")
    $dotnetInfo = [regex]::Replace($dotnetInfo, [regex]::Escape($repoRoot), '.', [System.Text.RegularExpressions.RegexOptions]::IgnoreCase)
    if ($HOME) {
        $dotnetInfo = [regex]::Replace($dotnetInfo, [regex]::Escape($HOME), '~', [System.Text.RegularExpressions.RegexOptions]::IgnoreCase)
    }
    if ($env:USERPROFILE -and $env:USERPROFILE -ne $HOME) {
        $dotnetInfo = [regex]::Replace($dotnetInfo, [regex]::Escape($env:USERPROFILE), '~', [System.Text.RegularExpressions.RegexOptions]::IgnoreCase)
    }
    $os = [System.Runtime.InteropServices.RuntimeInformation]::OSDescription
    $arch = [System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture
    $cpu = 'unknown'
    $ram = 'unknown'
    $power = 'n/a'
    if ($IsWindows -or $env:OS -eq 'Windows_NT') {
        $proc = Get-CimInstance -ClassName Win32_Processor | Select-Object -First 1
        $cpu = "$($proc.Name.Trim()) ($($proc.NumberOfCores) cores / $($proc.NumberOfLogicalProcessors) logical, max $($proc.MaxClockSpeed) MHz)"
        $ram = '{0:N1} GiB' -f ((Get-CimInstance -ClassName Win32_ComputerSystem).TotalPhysicalMemory / 1GB)
        $power = ((powercfg /getactivescheme) -join ' ').Trim()
    }
    elseif (Test-Path '/proc/cpuinfo') {
        $cpu = ((Get-Content '/proc/cpuinfo' | Where-Object { $_ -like 'model name*' } | Select-Object -First 1) -replace '^model name\s*:\s*', '') +
            " ($([Environment]::ProcessorCount) logical)"
        $ram = ((Get-Content '/proc/meminfo' | Select-Object -First 1) -replace '^MemTotal:\s*', '')
    }

    if ($WhatIfPreference) {
        $drySchedule = if ($Repeat -gt 1) { "Repeat=$Repeat, Seed=$Seed (separate process per class in deterministic shuffled order)" } else { 'Repeat=1 (single process)' }
        [void]$PSCmdlet.ShouldProcess($Project, "Run BenchmarkDotNet ($commandLine; Affinity=$affinitySummary; $drySchedule)")
        return
    }

    if (Test-Path $outDir) {
        Remove-Item -Recurse -Force $outDir
    }
    New-Item -ItemType Directory -Force -Path $outDir | Out-Null

    Write-Host "=== Building $Project (Release, net10.0) ==="
    & dotnet build $projectCsproj -c Release -f net10.0 --nologo
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to build $projectCsproj (exit code $LASTEXITCODE)."
    }

    $started = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')
    $exitCode = 0
    $log = Join-Path $outDir 'run.log'
    $scheduleRows = [System.Collections.Generic.List[string]]::new()

    if ($Repeat -eq 1) {
        $singleArgs = @('run', '-c', 'Release', '-f', 'net10.0', '--no-build', '--project', $projectPath, '--',
            '--job', $Job, '--filter', $Filter, '--artifacts', $outDir, '--exporters', 'fulljson') + $affinityCliArgs
        & dotnet @singleArgs *>&1 | Tee-Object -FilePath $log | Out-Host
        $exitCode = $LASTEXITCODE
        if ($exitCode -eq 0) {
            $exitCode = Test-BdnOutputValid -Dir $outDir -LogPath $log
        }
    }
    else {
        $listOutput = & dotnet run -c Release -f net10.0 --no-build --project $projectPath -- --filter $Filter --list flat
        if ($LASTEXITCODE -ne 0) {
            throw "Failed to list benchmarks for filter '$Filter' (exit code $LASTEXITCODE)."
        }

        $matchedMethods = [System.Collections.Generic.List[string]]::new()
        $unparsedLines = [System.Collections.Generic.List[string]]::new()
        foreach ($rawLine in $listOutput) {
            if ([string]::IsNullOrWhiteSpace([string]$rawLine)) {
                continue
            }
            $trimmed = ([string]$rawLine).Trim()
            if ($trimmed -match '^(?<fullName>(?:[^\s:(\[<]|<[^>\r\n]*>)+(?:\.(?:[^\s:(\[<]|<[^>\r\n]*>)+)+)(?:\s*(?:\(.*\)|\[.*\]))?$') {
                $matchedMethods.Add($Matches['fullName'])
            }
            else {
                $unparsedLines.Add($trimmed)
            }
        }

        if ($unparsedLines.Count -gt 0) {
            throw "Failed to parse benchmark list from '--list flat' for filter '$Filter' in ${Project}: unexpected line(s): $($unparsedLines -join '; ')"
        }
        if ($matchedMethods.Count -eq 0) {
            throw "No benchmarks matched filter '$Filter' in $Project."
        }

        $methodsByClass = [ordered]@{}
        foreach ($m in $matchedMethods) {
            $dot = $m.LastIndexOf('.')
            $cls = $m.Substring(0, $dot)
            if (-not $methodsByClass.Contains($cls)) {
                $methodsByClass[$cls] = [System.Collections.Generic.List[string]]::new()
            }
            if (-not $methodsByClass[$cls].Contains($m)) {
                $methodsByClass[$cls].Add($m)
            }
        }

        $classList = @($methodsByClass.Keys)
        $orderJson = (& dotnet $benchToolsDll order --classes ($classList -join ',') --repeat $Repeat --seed $Seed) -join "`n"
        if ($LASTEXITCODE -ne 0) {
            throw "Failed to generate deterministic run schedule via Aster.BenchTools."
        }
        $schedule = @($orderJson | ConvertFrom-Json)

        $allLogLines = [System.Collections.Generic.List[string]]::new()
        $stepIdx = 0
        foreach ($item in $schedule) {
            $stepIdx++
            $cls = [string]$item.className
            $runIdx = [int]$item.runIndex
            $shortClass = if ($cls.Contains('.')) { $cls.Substring($cls.LastIndexOf('.') + 1) } else { $cls }
            $runDir = Join-Path $outDir (Join-Path 'runs' ("run-{0:D2}-{1}" -f $runIdx, $shortClass))
            New-Item -ItemType Directory -Force -Path $runDir | Out-Null
            $runLog = Join-Path $runDir 'run.log'

            $classMethods = @($methodsByClass[$cls])
            $classFilterArgs = if ($Filter -eq '*') { @("$cls.*") } else { $classMethods }
            $scheduleRows.Add("| $stepIdx | $runIdx | ``$shortClass`` | ``$($classFilterArgs -join ' ')`` |")

            $affinityBadge = if ($topo.hexMask) { $topo.hexMask } else { 'none' }
            Write-Host "=== [$stepIdx/$($schedule.Count)] Run $runIdx/$Repeat : $shortClass (Affinity: $affinityBadge) ==="
            $runArgs = @('run', '-c', 'Release', '-f', 'net10.0', '--no-build', '--project', $projectPath, '--',
                '--job', $Job, '--filter') + $classFilterArgs + @('--artifacts', $runDir, '--exporters', 'fulljson') + $affinityCliArgs

            & dotnet @runArgs *>&1 | Tee-Object -FilePath $runLog | Out-Host
            $runExit = $LASTEXITCODE
            if (Test-Path $runLog) {
                $allLogLines.Add("=== [$stepIdx/$($schedule.Count)] Run $runIdx ($cls) ===")
                foreach ($line in (Get-Content $runLog)) {
                    $allLogLines.Add($line)
                }
            }

            if ($runExit -eq 0) {
                $runExit = Test-BdnOutputValid -Dir $runDir -LogPath $runLog
            }

            if ($runExit -ne 0 -and $exitCode -eq 0) {
                $exitCode = $runExit
            }
        }

        Set-Content -Path $log -Value ($allLogLines -join "`n") -Encoding utf8NoBOM
    }

    $finished = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')

    $bdnMatch = Select-String -Path $log -Pattern 'BenchmarkDotNet v[0-9.]+' | Select-Object -First 1
    $bdnVersion = if ($bdnMatch) { $bdnMatch.Matches[0].Value } else { 'unknown' }
    $bdnEnv = @(Get-ChildItem -Path $outDir -Recurse -Filter '*-report-github.md' | ForEach-Object {
            # BenchmarkDotNet's own HostEnvironmentInfo block (the ``` fenced header of the GitHub report).
            $lines = Get-Content $_.FullName
            $fence = [System.Collections.Generic.List[string]]::new()
            $inFence = $false
            foreach ($l in $lines) {
                if ($l -eq '```') {
                    if ($inFence) { break }
                    $inFence = $true
                    continue
                }
                if ($inFence) { $fence.Add($l) }
            }
            $fence -join "`n"
        } | Select-Object -First 1)

    $driftWarnings = @()
    $summarizeFailure = $null
    if ($exitCode -eq 0) {
        $sumJson = (& dotnet $benchToolsDll summarize --dir $outDir --title "Benchmark Summary ($Project, $Job)" --repeat $Repeat --seed $Seed --affinity-summary $affinitySummary --power-summary "$powerSource | $power") -join "`n"
        if ($LASTEXITCODE -ne 0) {
            $summarizeFailure = "Aster.BenchTools summarize failed with exit code $LASTEXITCODE."
            $exitCode = $LASTEXITCODE
        }
        elseif ([string]::IsNullOrWhiteSpace($sumJson)) {
            $summarizeFailure = "Aster.BenchTools summarize returned empty output."
            $exitCode = 1
        }
        else {
            try {
                $sumObj = $sumJson | ConvertFrom-Json
                if ($null -ne $sumObj.warnings) {
                    $driftWarnings = @($sumObj.warnings)
                    foreach ($w in $driftWarnings) {
                        Write-Warning $w
                    }
                }
            }
            catch {
                $summarizeFailure = "Failed to parse Aster.BenchTools summarize JSON output: $_"
                $exitCode = 1
            }
        }
    }

    $scheduleSection = ''
    if ($scheduleRows.Count -gt 0) {
        $scheduleSection = @"

## Repeat schedule (seed $Seed)

| Step | Run | Class | Filter |
|---:|---:|---|---|
$($scheduleRows -join "`n")
"@
    }

    $warningSection = ''
    if ($driftWarnings.Count -gt 0) {
        $warningLines = $driftWarnings | ForEach-Object { "> **WARNING:** $_" }
        $warningSection = "`n$($warningLines -join "`n")`n"
    }

    $groupScopeSection = ''
    if ($topo.isGroup0Only) {
        $groupScopeSection = "`n> **CPU group note:** System has $($topo.systemLogicalCount) logical processors (> 64 LP across $($topo.groupCount) processor groups); CPU topology and affinity masks cover processor group 0 only (up to 64 LPs).`n"
    }

    $reproRepeatPart = if ($Repeat -gt 1) { " -Repeat $Repeat -Seed $Seed" } else { '' }
    $envMd = @"
# Benchmark environment

| Item | Value |
|---|---|
| Project | ``tests/Benchmarks/$Project`` (net10.0, Release) |
| Job | ``$Job`` ($bdnVersion) |
| Filter | ``$Filter`` |
| Repeat / Seed | $Repeat / $Seed |
| Commit | ``$fullSha``$(if ($dirty) { ' (working tree has uncommitted changes under src/, tests/Benchmarks/, or eng/)' } else { '' }) |
| .NET SDK | $sdkVersion (pinned by global.json: $pinnedSdk) |
| OS | $os ($arch) |
| CPU | $cpu |
| Hybrid CPU | $hybridSummary |
| Affinity | $affinitySummary |
| RAM | $ram |
| Power plan | $power |
| Power source (AC/Battery) | $powerSource |
| Started / finished (UTC) | $started / $finished |
| Exit code | $exitCode |

Machine idle note: run on a developer workstation; no other benchmark was running, background load not controlled.
Reporting rule (§R1.12): only state a result is faster when the ``Mean +/- Error`` intervals do not overlap; otherwise report no meaningful difference.
$warningSection$groupScopeSection$scheduleSection
## BenchmarkDotNet host environment

``````
$($bdnEnv -join "`n")
``````

## Reproduce

``````
pwsh eng/scripts/bench.ps1 -Project $Project -Job $Job -Filter '$Filter' -Label $Label -Affinity $Affinity$reproRepeatPart
``````

Underlying command:

``````
$commandLine
``````

## dotnet --info

``````
$dotnetInfo
``````
"@
    Set-Content -Path (Join-Path $outDir 'environment.md') -Value $envMd -Encoding utf8NoBOM

    if ($summarizeFailure) {
        throw $summarizeFailure
    }

    if ($exitCode -ne 0) {
        throw "Benchmark run failed with exit code $exitCode (see $log)."
    }

    if ($CopyTo) {
        $expandedCopyTo = $CopyTo -replace '\{sha\}', $sha
        if ([IO.Path]::IsPathRooted($expandedCopyTo)) {
            throw "-CopyTo must be a repository-relative path."
        }
        $repoFull = [IO.Path]::GetFullPath($repoRoot).TrimEnd('\', '/')
        $root = $repoFull + [IO.Path]::DirectorySeparatorChar
        $target = [IO.Path]::GetFullPath((Join-Path $repoRoot $expandedCopyTo))
        if (-not ($target.Equals($repoFull, [StringComparison]::OrdinalIgnoreCase) -or $target.StartsWith($root, [StringComparison]::OrdinalIgnoreCase))) {
            throw "-CopyTo must resolve inside the repository."
        }
        New-Item -ItemType Directory -Force -Path $target | Out-Null
        Copy-Item (Join-Path $outDir 'environment.md') $target -Force
        foreach ($extra in @('summary.md', 'summary.json')) {
            $extraPath = Join-Path $outDir $extra
            if (Test-Path $extraPath) {
                Copy-Item $extraPath $target -Force
            }
        }
        Get-ChildItem -Path $outDir -Recurse -Include '*-report-full.json', '*-report-github.md' | ForEach-Object {
            $rel = [IO.Path]::GetRelativePath($outDir, $_.FullName)
            $dest = Join-Path $target $rel
            $destDir = Split-Path -Parent $dest
            if ($destDir) {
                New-Item -ItemType Directory -Force -Path $destDir | Out-Null
            }
            Copy-Item $_.FullName $dest -Force
        }
        Write-Host "Copied reports to $target"
    }

    Write-Host "Benchmark artifacts: $outDir"
}
finally {
    Pop-Location
}
