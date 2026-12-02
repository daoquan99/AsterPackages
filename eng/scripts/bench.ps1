<#
.SYNOPSIS
    Runs an ASTER BenchmarkDotNet project and records a reproducible Environment section (tech-design-p6-p9 §R1.12, §6.7).

.DESCRIPTION
    Builds and runs tests/Benchmarks/<Project> in Release for net10.0 with an explicit BenchmarkDotNet job, writes the raw
    BenchmarkDotNet artifacts (*-report-full.json, *-report-github.md, ...) to artifacts/bench/<Label>-<sha>/ and an
    environment.md next to them (commit SHA, dirty flag, dotnet --info, OS, CPU, RAM, power plan, job, exact command).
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

.PARAMETER CopyTo
    Optional repository-relative folder to copy the Markdown and JSON reports plus environment.md into
    (for example docs/benchmarks/baseline-<sha>). Logs are never copied.

.EXAMPLE
    pwsh eng/scripts/bench.ps1 -Project Aster.Benchmarks -Job default -Label baseline -CopyTo docs/benchmarks/baseline-{sha}
#>
[CmdletBinding()]
param(
    [ValidateSet('Aster.Benchmarks', 'Aster.Benchmarks.Comparison', 'Aster.Benchmarks.Frameworks', 'Aster.Benchmarks.Messaging')]
    [string] $Project = 'Aster.Benchmarks',

    [ValidateSet('default', 'short', 'dry')]
    [string] $Job = 'default',

    [ValidatePattern('^[A-Za-z0-9_.*?:-]+$')]
    [string] $Filter = '*',

    [ValidatePattern('^[a-z0-9][a-z0-9-]*$')]
    [string] $Label = 'run',

    [string] $CopyTo
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..' '..')).Path
Push-Location $repoRoot
try {
    $sha = (git rev-parse --short=7 HEAD).Trim()
    $fullSha = (git rev-parse HEAD).Trim()
    $dirty = [bool](git status --porcelain -- src tests/Benchmarks eng/scripts/bench.ps1)

    $globalJsonPath = Join-Path $repoRoot 'global.json'
    if (-not (Test-Path $globalJsonPath)) {
        throw "Expected global.json at repository root: $globalJsonPath"
    }
    $pinnedSdk = (Get-Content $globalJsonPath -Raw | ConvertFrom-Json).sdk.version

    $outDir = Join-Path $repoRoot (Join-Path 'artifacts' (Join-Path 'bench' "$Label-$sha"))
    if (Test-Path $outDir) {
        Remove-Item -Recurse -Force $outDir
    }
    New-Item -ItemType Directory -Force -Path $outDir | Out-Null

    $projectPath = Join-Path $repoRoot (Join-Path 'tests' (Join-Path 'Benchmarks' $Project))
    $benchArgs = @(
        'run', '-c', 'Release', '-f', 'net10.0', '--project', $projectPath, '--',
        '--job', $Job, '--filter', $Filter, '--artifacts', $outDir, '--exporters', 'fulljson'
    )
    $commandLine = ('dotnet ' + ($benchArgs -join ' ')).Replace($repoRoot, '.')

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

    $started = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')
    $log = Join-Path $outDir 'run.log'
    & dotnet @benchArgs *>&1 | Tee-Object -FilePath $log | Out-Host
    $exitCode = $LASTEXITCODE
    $finished = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')

    # BenchmarkDotNet exits 0 even when a benchmark failed to build, matched zero benchmarks, or emitted empty output; treat that as a failed run.
    if ($exitCode -eq 0 -and (-not (Test-Path $log) -or [string]::IsNullOrWhiteSpace((Get-Content -Path $log -Raw)))) {
        $exitCode = 3
    }

    if ($exitCode -eq 0 -and (Select-String -Path $log -Pattern 'Benchmarks with issues:|// Build Error|has failed to build|Benchmark parity/fairness check failed|Unhandled exception|No benchmarks were found|There are no benchmarks found|No matching benchmarks' -Quiet)) {
        $exitCode = 2
    }

    $fullJsonReports = @(Get-ChildItem -Path $outDir -Recurse -Filter '*-report-full.json')
    if ($exitCode -eq 0 -and $fullJsonReports.Count -eq 0) {
        $exitCode = 3
    }

    if ($exitCode -eq 0) {
        foreach ($reportFile in $fullJsonReports) {
            $rawReport = Get-Content -Path $reportFile.FullName -Raw
            if ([string]::IsNullOrWhiteSpace($rawReport)) {
                $exitCode = 4
                break
            }

            $parsedReport = $rawReport | ConvertFrom-Json
            $benchCount = if ($null -ne $parsedReport -and $null -ne $parsedReport.Benchmarks) { @($parsedReport.Benchmarks).Count } else { 0 }
            if ($benchCount -eq 0) {
                $exitCode = 4
                break
            }
        }
    }

    if ($exitCode -eq 0) {
        $markdownReports = @(Get-ChildItem -Path $outDir -Recurse -Filter '*-report-github.md')
        foreach ($mdFile in $markdownReports) {
            if ([string]::IsNullOrWhiteSpace((Get-Content -Path $mdFile.FullName -Raw))) {
                $exitCode = 4
                break
            }
        }
    }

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

    $envMd = @"
# Benchmark environment

| Item | Value |
|---|---|
| Project | ``tests/Benchmarks/$Project`` (net10.0, Release) |
| Job | ``$Job`` ($bdnVersion) |
| Filter | ``$Filter`` |
| Commit | ``$fullSha``$(if ($dirty) { ' (working tree has uncommitted changes under src/, tests/Benchmarks/, or eng/scripts/bench.ps1)' } else { '' }) |
| .NET SDK | $sdkVersion (pinned by global.json: $pinnedSdk) |
| OS | $os ($arch) |
| CPU | $cpu |
| RAM | $ram |
| Power plan | $power |
| Started / finished (UTC) | $started / $finished |
| Exit code | $exitCode |

Machine idle note: run on a developer workstation; no other benchmark was running, background load not controlled.
Reporting rule (§R1.12): only state a result is faster when the ``Mean +/- Error`` intervals do not overlap; otherwise report no meaningful difference.

## BenchmarkDotNet host environment

``````
$($bdnEnv -join "`n")
``````

## Reproduce

``````
pwsh eng/scripts/bench.ps1 -Project $Project -Job $Job -Filter '$Filter' -Label $Label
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
        Get-ChildItem -Path $outDir -Recurse -Include '*-report-full.json', '*-report-github.md' |
            Copy-Item -Destination $target -Force
        Write-Host "Copied reports to $target"
    }

    Write-Host "Benchmark artifacts: $outDir"
}
finally {
    Pop-Location
}
