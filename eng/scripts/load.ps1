#requires -Version 7.0
<#
.SYNOPSIS
    Runs ASTER LoadHarness scenarios sequentially and generates Markdown/JSON reports (tech-design-p10 §3, ADR-025).
.DESCRIPTION
    Builds tests/Load/Aster.LoadHarness in Release, executes the selected scenario(s) one at a time
    (avoiding Docker resource contention), collects host/Docker/WSL2 environment metadata, computes
    per-scenario median and min-max metrics across runs, and writes the consolidated Markdown report to
    docs/benchmarks/load-<label>-<sha>.md (or -OutputPath).
.PARAMETER Scenario
    Scenario ID(s), 'all' (every implemented scenario reported by --help), 'w2-load' (8 W2 scenarios), or 'outbox-batch' (outbox.<db>.enqueue-batch scenarios).
.PARAMETER Label
    Report label used in docs/benchmarks/load-<label>-<sha>.md (e.g. 'before', 'after', 'smoke'). Defaults to 'before'.
.PARAMETER Smoke
    Applies short smoke defaults (Messages=50, Warmup=10, Repeat=1, MaxDuration=120s, Producers=4, ConsumerConcurrency=4,
    Prefetch=16 for non-soak/chaos scenarios that use it, OutboxBatch=25, Label='smoke') when not explicitly provided,
    and writes the Markdown report under ArtifactsDir unless -OutputPath is specified (preventing accidental creation of
    official docs/benchmarks/load-before-<sha>.md per R10-21). Note: soak.*/chaos.* scenarios receive --prefetch,
    --max-duration, --outbox-concurrency, and --outbox-batch only when explicitly specified by the user.
.PARAMETER OutputPath
    Explicit Markdown output path. Defaults to docs/benchmarks/load-<label>-<sha>.md (or inside ArtifactsDir under -Smoke).
.PARAMETER ArtifactsDir
    Directory for raw JSONL and per-scenario summary files. Defaults to artifacts/load/<sha> (or artifacts/load/smoke-<sha> under -Smoke).
.PARAMETER Affinity
    CPU affinity mode for the LoadHarness process: 'auto' (default: pin to P-core mask on hybrid CPUs, else none), 'none', or a non-zero hex mask (e.g. '0xFFF'). Docker containers are not pinned.
.PARAMETER NoBuild
    Skips the initial dotnet build of Aster.LoadHarness.
#>
[CmdletBinding(SupportsShouldProcess)]
param(
    [ValidateNotNullOrEmpty()]
    [string[]] $Scenario = @('all'),

    [ValidatePattern('^[a-z0-9][a-z0-9-]*$')]
    [string] $Label = 'before',

    [int] $Messages = 100000,
    [int] $Warmup = 5000,
    [int] $PayloadBytes = 512,
    [int] $Producers = 16,
    [int] $ConsumerConcurrency = 16,
    [string] $Prefetch = '',
    [int] $Repeat = 3,
    [string] $MaxDuration = '600s',

    [ValidateSet('single', 'batch')]
    [string] $PublishMode = 'single',

    [ValidateRange(1, 1000)]
    [int] $BatchSize = 100,
    [int] $OutboxConcurrency = 1,
    [int] $OutboxBatch = 50,
    [Nullable[int]] $KafkaLingerMs,
    [Nullable[int]] $KafkaBatchBytes,

    [ValidateSet('none', 'lz4', 'zstd', 'gzip', 'snappy')]
    [string] $KafkaCompression = 'none',

    [double] $InboxDuplicates = 0.0,

    [ValidateSet('insert-first', 'check-first')]
    [string] $InboxCheck = 'insert-first',

    [ValidatePattern('^(auto|none|(0[xX])?[0-9a-fA-F]+)$')]
    [string] $Affinity = 'auto',

    [ValidateRange(1, 128)]
    [Nullable[int]] $RabbitPublisherChannels,

    [string] $SoakDuration,
    [string] $SoakWarmup,
    [string] $SampleInterval,
    [Nullable[double]] $TargetRate,
    [Nullable[double]] $MaxRssGrowthPct,
    [string] $ChaosFaults,
    [Nullable[int]] $ChaosPauseSeconds,
    [Nullable[int]] $ChaosRounds,
    [string] $ChaosInterval,
    [string] $ChaosRecoveryTimeout,

    [ValidateSet('auto', 'broker', 'db', 'both')]
    [string] $ChaosTarget,
    [Nullable[double]] $ChaosMaxDupRatio,

    [string] $ArtifactsDir,
    [string] $OutputPath,
    [switch] $Smoke,
    [switch] $NoBuild
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$userSpecifiedPrefetch = $PSBoundParameters.ContainsKey('Prefetch') -and -not [string]::IsNullOrWhiteSpace($Prefetch)

if ($Smoke) {
    if (-not $PSBoundParameters.ContainsKey('Messages')) { $Messages = 50 }
    if (-not $PSBoundParameters.ContainsKey('Warmup')) { $Warmup = 10 }
    if (-not $PSBoundParameters.ContainsKey('Repeat')) { $Repeat = 1 }
    if (-not $PSBoundParameters.ContainsKey('MaxDuration')) { $MaxDuration = '120s' }
    if (-not $PSBoundParameters.ContainsKey('Producers')) { $Producers = 4 }
    if (-not $PSBoundParameters.ContainsKey('ConsumerConcurrency')) { $ConsumerConcurrency = 4 }
    if (-not $PSBoundParameters.ContainsKey('Prefetch')) { $Prefetch = '16' }
    if (-not $PSBoundParameters.ContainsKey('OutboxBatch')) { $OutboxBatch = 25 }
    if (-not $PSBoundParameters.ContainsKey('Label')) { $Label = 'smoke' }
}

$prefetchSpecified = -not [string]::IsNullOrWhiteSpace($Prefetch)
$normalizedPrefetch = if ($prefetchSpecified) { $Prefetch.Trim() } else { 'default' }
if ($prefetchSpecified) {
    if ($normalizedPrefetch.Equals('auto', [System.StringComparison]::OrdinalIgnoreCase)) {
        $normalizedPrefetch = 'auto'
    }
    else {
        [int]$parsedPrefetch = 0
        if (-not [int]::TryParse($normalizedPrefetch, [System.Globalization.NumberStyles]::Integer, [System.Globalization.CultureInfo]::InvariantCulture, [ref]$parsedPrefetch) -or $parsedPrefetch -lt 1 -or $parsedPrefetch -gt 65535) {
            throw "Invalid -Prefetch '$Prefetch': expected 'auto' or an integer between 1 and 65535."
        }
        $normalizedPrefetch = $parsedPrefetch.ToString([System.Globalization.CultureInfo]::InvariantCulture)
    }
}

function Get-Median {
    param([double[]] $Values)
    if (-not $Values -or $Values.Count -eq 0) { return 0.0 }
    $sorted = @($Values | Sort-Object)
    $mid = [int][Math]::Floor($sorted.Count / 2)
    if ($sorted.Count % 2 -eq 0) {
        return ($sorted[$mid - 1] + $sorted[$mid]) / 2.0
    }
    return $sorted[$mid]
}

function Scrub-LocalPaths {
    param([string] $Text, [string] $RepoRoot)
    if ([string]::IsNullOrEmpty($Text)) { return $Text }
    $scrubbed = $Text.Replace($RepoRoot, '.')
    if ($HOME) { $scrubbed = $scrubbed.Replace($HOME, '~') }
    if ($env:USERPROFILE -and $env:USERPROFILE -ne $HOME) {
        $scrubbed = $scrubbed.Replace($env:USERPROFILE, '~')
    }
    return $scrubbed
}

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..' '..')).Path
$harnessProject = 'tests/Load/Aster.LoadHarness/Aster.LoadHarness.csproj'
$inv = [System.Globalization.CultureInfo]::InvariantCulture

Push-Location $repoRoot
try {
    $sha = (git rev-parse --short=7 HEAD).Trim()
    $fullSha = (git rev-parse HEAD).Trim()
    $dirty = [bool](git status --porcelain -- src tests/Load eng/scripts/load.ps1)

    $globalJsonPath = Join-Path $repoRoot 'global.json'
    $pinnedSdk = if (Test-Path $globalJsonPath) {
        (Get-Content $globalJsonPath -Raw | ConvertFrom-Json).sdk.version
    }
    else {
        'unknown'
    }
    $sdkVersion = (& dotnet --version).Trim()

    if (-not $ArtifactsDir) {
        $folderName = if ($Smoke) { "smoke-$sha" } else { $sha }
        $ArtifactsDir = Join-Path $repoRoot (Join-Path 'artifacts' (Join-Path 'load' $folderName))
    }
    elseif (-not [IO.Path]::IsPathRooted($ArtifactsDir)) {
        $ArtifactsDir = Join-Path $repoRoot $ArtifactsDir
    }
    New-Item -ItemType Directory -Force -Path $ArtifactsDir | Out-Null

    if (-not $OutputPath) {
        if ($Smoke) {
            $OutputPath = Join-Path $ArtifactsDir "load-$Label-$sha.md"
        }
        else {
            $OutputPath = Join-Path $repoRoot (Join-Path 'docs' (Join-Path 'benchmarks' "load-$Label-$sha.md"))
        }
    }
    elseif (-not [IO.Path]::IsPathRooted($OutputPath)) {
        $OutputPath = Join-Path $repoRoot $OutputPath
    }
    $outputParent = Split-Path -Parent $OutputPath
    if ($outputParent) {
        New-Item -ItemType Directory -Force -Path $outputParent | Out-Null
    }

    if (-not $NoBuild) {
        Write-Host "=== Building $harnessProject (Release) ==="
        & dotnet build $harnessProject -c Release
        if ($LASTEXITCODE -ne 0) {
            throw "Failed to build $harnessProject (exit code $LASTEXITCODE)."
        }
    }

    $w2Scenarios = @(
        'rabbitmq.publish',
        'rabbitmq.e2e',
        'kafka.publish',
        'kafka.e2e',
        'outbox.sqlserver.enqueue',
        'outbox.sqlserver.rabbitmq',
        'outbox.sqlserver.kafka',
        'inbox.sqlserver'
    )

    $outboxBatchScenarios = @(
        'outbox.sqlserver.enqueue-batch',
        'outbox.postgresql.enqueue-batch',
        'outbox.mongodb.enqueue-batch'
    )

    $soakScenarios = @(
        'soak.rabbitmq.e2e',
        'soak.kafka.e2e',
        'soak.outbox.sqlserver.rabbitmq'
    )

    $chaosScenarios = @(
        'chaos.rabbitmq.e2e',
        'chaos.kafka.e2e',
        'chaos.redis.e2e',
        'chaos.outbox.sqlserver.rabbitmq',
        'chaos.outbox.postgresql.rabbitmq'
    )

    $selectedScenarios = [System.Collections.Generic.List[string]]::new()
    $expandedItems = @($Scenario | ForEach-Object { $_ -split ',' } | ForEach-Object { $_.Trim() } | Where-Object { $_ })
    if ($expandedItems.Count -eq 0) {
        Write-Error "At least one scenario must be specified." -ErrorAction Continue
        exit 2
    }
    foreach ($item in $expandedItems) {
        if ($item -notmatch '^[a-z0-9][a-z0-9.-]*$') {
            Write-Error "Invalid scenario identifier '$item'." -ErrorAction Continue
            exit 2
        }
    }
    foreach ($item in $expandedItems) {
        if ($item -eq 'all') {
            $helpLines = & dotnet run -c Release --no-build --project $harnessProject -- --help
            if ($LASTEXITCODE -ne 0) {
                throw "Failed to query implemented scenarios via --help (exit code $LASTEXITCODE)."
            }
            $implLine = $helpLines | Where-Object { $_ -match '^Implemented scenarios \(\d+\):\s*(.+)$' } | Select-Object -First 1
            if (-not $implLine) {
                throw "Could not parse implemented scenarios from --help output."
            }
            $rawList = ($Matches[1]).Trim()
            if ($rawList -eq '(none)') {
                throw "No implemented load scenarios were discovered."
            }
            foreach ($s in ($rawList -split ',')) {
                $trimmed = $s.Trim()
                if ($trimmed -and ($trimmed -notlike 'soak.*') -and ($trimmed -notlike 'chaos.*') -and -not $selectedScenarios.Contains($trimmed)) {
                    $selectedScenarios.Add($trimmed)
                }
            }
        }
        elseif ($item -eq 'w2-load') {
            foreach ($s in $w2Scenarios) {
                if (-not $selectedScenarios.Contains($s)) {
                    $selectedScenarios.Add($s)
                }
            }
        }
        elseif ($item -eq 'outbox-batch') {
            foreach ($s in $outboxBatchScenarios) {
                if (-not $selectedScenarios.Contains($s)) {
                    $selectedScenarios.Add($s)
                }
            }
        }
        elseif ($item -eq 'soak') {
            foreach ($s in $soakScenarios) {
                if (-not $selectedScenarios.Contains($s)) {
                    $selectedScenarios.Add($s)
                }
            }
        }
        elseif ($item -eq 'chaos') {
            foreach ($s in $chaosScenarios) {
                if (-not $selectedScenarios.Contains($s)) {
                    $selectedScenarios.Add($s)
                }
            }
        }
        else {
            if (-not $selectedScenarios.Contains($item)) {
                $selectedScenarios.Add($item)
            }
        }
    }

    # --- Collect host, Docker, and WSL2 environment ---
    $osDesc = [System.Runtime.InteropServices.RuntimeInformation]::OSDescription
    $osArch = [System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture
    $frameworkDesc = [System.Runtime.InteropServices.RuntimeInformation]::FrameworkDescription
    $cpu = 'unknown'
    $ram = 'unknown'
    $powerPlan = 'n/a'
    if ($IsWindows -or $env:OS -eq 'Windows_NT') {
        $proc = Get-CimInstance -ClassName Win32_Processor | Select-Object -First 1
        $cpu = "$($proc.Name.Trim()) ($($proc.NumberOfCores) cores / $($proc.NumberOfLogicalProcessors) logical, max $($proc.MaxClockSpeed) MHz)"
        $ram = '{0:N1} GiB' -f ((Get-CimInstance -ClassName Win32_ComputerSystem).TotalPhysicalMemory / 1GB)
        $powerPlan = ((powercfg /getactivescheme) -join ' ').Trim()
    }
    elseif (Test-Path '/proc/cpuinfo') {
        $cpu = ((Get-Content '/proc/cpuinfo' | Where-Object { $_ -like 'model name*' } | Select-Object -First 1) -replace '^model name\s*:\s*', '') +
            " ($([Environment]::ProcessorCount) logical)"
        $ram = ((Get-Content '/proc/meminfo' | Select-Object -First 1) -replace '^MemTotal:\s*', '')
    }

    $benchToolsProj = Join-Path $repoRoot (Join-Path 'eng' (Join-Path 'Aster.BenchTools' 'Aster.BenchTools.csproj'))
    $benchToolsDll = Join-Path $repoRoot (Join-Path 'eng' (Join-Path 'Aster.BenchTools' (Join-Path 'bin' (Join-Path 'Release' (Join-Path 'net10.0' 'Aster.BenchTools.dll')))))
    if (-not (Test-Path $benchToolsDll)) {
        & dotnet build $benchToolsProj -c Release --nologo -v q
        if ($LASTEXITCODE -ne 0) {
            throw "Failed to build $benchToolsProj (exit code $LASTEXITCODE)."
        }
    }
    $topoJson = (& dotnet $benchToolsDll affinity --resolve $Affinity --json) -join "`n"
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to resolve CPU topology/affinity via Aster.BenchTools."
    }
    $topo = $topoJson | ConvertFrom-Json
    $isHybridCpu = [bool]$topo.isHybrid
    $hybridDisplay = if ($isHybridCpu) {
        "yes ($($topo.pCorePhysicalCount)P/$($topo.pCoreLogicalCount)T P-mask $($topo.pCoreHexMask), $($topo.eCorePhysicalCount)E/$($topo.eCoreLogicalCount)T E-mask $($topo.eCoreHexMask))"
    }
    else {
        "no ($($topo.totalLogicalCount) logical CPUs)"
    }
    $affinityDisplay = if ($topo.applied) {
        "$($topo.mode) -> $($topo.hexMask) ($($topo.reason))"
    }
    else {
        "$($topo.mode) -> none ($($topo.reason))"
    }
    $powerSource = [string]$topo.powerSource

    $dockerVersion = 'unknown'
    $wslKernel = 'unknown'
    try {
        $dv = (& docker version --format '{{.Server.Version}}' 2>$null)
        if ($LASTEXITCODE -eq 0 -and $dv) { $dockerVersion = ($dv -join '').Trim() }
        $wk = (& docker info --format '{{.KernelVersion}}' 2>$null)
        if ($LASTEXITCODE -eq 0 -and $wk) { $wslKernel = ($wk -join '').Trim() }
    }
    catch {
        # Keep unknown fallback if docker metadata lookup fails.
    }

    $allRuns = [System.Collections.Generic.List[object]]::new()
    $scenarioExitFailure = 0
    $hasParamError = $false
    $anyMissingJsonl = $false
    $skippedScenarios = [System.Collections.Generic.HashSet[string]]::new([System.StringComparer]::Ordinal)
    $scenarioErrors = [System.Collections.Generic.List[string]]::new()
    $runCommands = [System.Collections.Generic.List[string]]::new()

    foreach ($sc in $selectedScenarios) {
        $scOutDir = Join-Path $ArtifactsDir $sc
        New-Item -ItemType Directory -Force -Path $scOutDir | Out-Null

        $isSoakOrChaos = ($sc -like 'soak.*') -or ($sc -like 'chaos.*')
        $cliArgs = [System.Collections.Generic.List[string]]@(
            '--scenario', $sc,
            '--messages', $Messages.ToString($inv),
            '--warmup', $Warmup.ToString($inv),
            '--payload-bytes', $PayloadBytes.ToString($inv),
            '--producers', $Producers.ToString($inv),
            '--consumer-concurrency', $ConsumerConcurrency.ToString($inv),
            '--repeat', $Repeat.ToString($inv),
            '--publish-mode', $PublishMode,
            '--batch-size', $BatchSize.ToString($inv),
            '--kafka-compression', $KafkaCompression,
            '--inbox-duplicates', $InboxDuplicates.ToString('0.###', $inv),
            '--inbox-check', $InboxCheck,
            '--affinity', $Affinity,
            '--out', $scOutDir
        )

        if ($prefetchSpecified -and (-not $isSoakOrChaos -or $userSpecifiedPrefetch)) {
            $cliArgs.Add('--prefetch'); $cliArgs.Add($normalizedPrefetch)
        }
        if (-not $isSoakOrChaos -or $PSBoundParameters.ContainsKey('MaxDuration')) {
            $cliArgs.Add('--max-duration'); $cliArgs.Add($MaxDuration)
        }
        if (-not $isSoakOrChaos -or $PSBoundParameters.ContainsKey('OutboxConcurrency')) {
            $cliArgs.Add('--outbox-concurrency'); $cliArgs.Add($OutboxConcurrency.ToString($inv))
        }
        if (-not $isSoakOrChaos -or $PSBoundParameters.ContainsKey('OutboxBatch')) {
            $cliArgs.Add('--outbox-batch'); $cliArgs.Add($OutboxBatch.ToString($inv))
        }

        if ($SoakDuration) { $cliArgs.Add('--soak-duration'); $cliArgs.Add($SoakDuration) }
        if ($SoakWarmup) { $cliArgs.Add('--soak-warmup'); $cliArgs.Add($SoakWarmup) }
        if ($SampleInterval) { $cliArgs.Add('--sample-interval'); $cliArgs.Add($SampleInterval) }
        if ($null -ne $TargetRate) { $cliArgs.Add('--target-rate'); $cliArgs.Add(([double]$TargetRate).ToString($inv)) }
        if ($null -ne $MaxRssGrowthPct) { $cliArgs.Add('--max-rss-growth-pct'); $cliArgs.Add(([double]$MaxRssGrowthPct).ToString($inv)) }
        if ($ChaosFaults) { $cliArgs.Add('--chaos-faults'); $cliArgs.Add($ChaosFaults) }
        if ($null -ne $ChaosPauseSeconds) { $cliArgs.Add('--chaos-pause-seconds'); $cliArgs.Add(([int]$ChaosPauseSeconds).ToString($inv)) }
        if ($null -ne $ChaosRounds) { $cliArgs.Add('--chaos-rounds'); $cliArgs.Add(([int]$ChaosRounds).ToString($inv)) }
        if ($ChaosInterval) { $cliArgs.Add('--chaos-interval'); $cliArgs.Add($ChaosInterval) }
        if ($ChaosRecoveryTimeout) { $cliArgs.Add('--chaos-recovery-timeout'); $cliArgs.Add($ChaosRecoveryTimeout) }
        if ($ChaosTarget) { $cliArgs.Add('--chaos-target'); $cliArgs.Add($ChaosTarget) }
        if ($null -ne $ChaosMaxDupRatio) { $cliArgs.Add('--chaos-max-dup-ratio'); $cliArgs.Add(([double]$ChaosMaxDupRatio).ToString($inv)) }

        if ($null -ne $KafkaLingerMs) {
            $cliArgs.Add('--kafka-linger-ms')
            $cliArgs.Add(([int]$KafkaLingerMs).ToString($inv))
        }
        if ($null -ne $KafkaBatchBytes) {
            $cliArgs.Add('--kafka-batch-bytes')
            $cliArgs.Add(([int]$KafkaBatchBytes).ToString($inv))
        }
        if ($null -ne $RabbitPublisherChannels) {
            $cliArgs.Add('--rabbit-publisher-channels')
            $cliArgs.Add(([int]$RabbitPublisherChannels).ToString($inv))
        }

        $displayCmd = Scrub-LocalPaths ("dotnet run -c Release --project $harnessProject -- " + ($cliArgs -join ' ')) $repoRoot
        $runCommands.Add($displayCmd)

        if (-not $PSCmdlet.ShouldProcess($sc, "Run LoadHarness ($displayCmd)")) {
            [void]$skippedScenarios.Add($sc)
            continue
        }

        Write-Host "=== Running scenario [$sc] ($Repeat run(s)) ==="
        & dotnet run -c Release --no-build --project $harnessProject -- @cliArgs
        $exitCode = $LASTEXITCODE

        if ($exitCode -eq 2) {
            $errMsg = "Scenario '$sc' exited with parameter error code 2."
            Write-Error $errMsg -ErrorAction Continue
            $scenarioErrors.Add($errMsg)
            $hasParamError = $true
            if ($scenarioExitFailure -eq 0) { $scenarioExitFailure = 2 }
            continue
        }

        if ($exitCode -ne 0) {
            if ($scenarioExitFailure -ne 2) {
                $scenarioExitFailure = $exitCode
            }
            Write-Warning "Scenario '$sc' exited with code $exitCode."
        }

        $jsonlPath = Join-Path $scOutDir "$sc.jsonl"
        if (-not (Test-Path $jsonlPath)) {
            $errMsg = "Expected JSONL output not found for scenario '$sc' (exit code $exitCode): $jsonlPath"
            Write-Error $errMsg -ErrorAction Continue
            $scenarioErrors.Add($errMsg)
            $anyMissingJsonl = $true
            if ($scenarioExitFailure -eq 0) { $scenarioExitFailure = 3 }
            continue
        }

        foreach ($line in (Get-Content $jsonlPath)) {
            if ([string]::IsNullOrWhiteSpace($line)) { continue }
            $allRuns.Add(($line | ConvertFrom-Json))
        }
    }

    $hasNonSoakOrChaos = @($selectedScenarios | Where-Object { ($_ -notlike 'soak.*') -and ($_ -notlike 'chaos.*') }).Count -gt 0
    $hasSoakOrChaos = @($selectedScenarios | Where-Object { ($_ -like 'soak.*') -or ($_ -like 'chaos.*') }).Count -gt 0

    $images = @($allRuns | ForEach-Object { $_.containerImage } | Where-Object { $_ } | Select-Object -Unique)
    $reproArgs = @("pwsh eng/scripts/load.ps1 -Scenario $($selectedScenarios -join ',') -Label $Label -Messages $Messages -Warmup $Warmup -PayloadBytes $PayloadBytes -Producers $Producers -ConsumerConcurrency $ConsumerConcurrency -Repeat $Repeat -MaxDuration $MaxDuration -PublishMode $PublishMode -BatchSize $BatchSize -OutboxConcurrency $OutboxConcurrency -OutboxBatch $OutboxBatch -KafkaCompression $KafkaCompression -InboxDuplicates $($InboxDuplicates.ToString('0.###', $inv)) -InboxCheck $InboxCheck -Affinity $Affinity")
    if ($userSpecifiedPrefetch) {
        $reproArgs += "-Prefetch $normalizedPrefetch"
    }
    elseif ($Smoke -and $prefetchSpecified -and $hasNonSoakOrChaos -and -not $hasSoakOrChaos) {
        $reproArgs += "-Prefetch $normalizedPrefetch"
    }
    elseif ($Smoke -and $prefetchSpecified -and $hasNonSoakOrChaos -and $hasSoakOrChaos) {
        $reproArgs += '-Smoke'
    }
    if ($null -ne $KafkaLingerMs) { $reproArgs += "-KafkaLingerMs $([int]$KafkaLingerMs)" }
    if ($null -ne $KafkaBatchBytes) { $reproArgs += "-KafkaBatchBytes $([int]$KafkaBatchBytes)" }
    if ($null -ne $RabbitPublisherChannels) { $reproArgs += "-RabbitPublisherChannels $([int]$RabbitPublisherChannels)" }
    $reproCmd = $reproArgs -join ' '

    $prefetchDisplay = if ($userSpecifiedPrefetch) {
        $normalizedPrefetch
    }
    elseif ($prefetchSpecified -and $hasNonSoakOrChaos -and -not $hasSoakOrChaos) {
        $normalizedPrefetch
    }
    elseif ($prefetchSpecified -and $hasNonSoakOrChaos -and $hasSoakOrChaos) {
        "$normalizedPrefetch (non-soak/chaos); default (soak/chaos)"
    }
    else {
        'default'
    }
    $lingerDisplay = if ($null -ne $KafkaLingerMs) { ([int]$KafkaLingerMs).ToString($inv) } else { 'default' }
    $batchBytesDisplay = if ($null -ne $KafkaBatchBytes) { ([int]$KafkaBatchBytes).ToString($inv) } else { 'default' }
    $pubChannelsDisplay = if ($null -ne $RabbitPublisherChannels) { ([int]$RabbitPublisherChannels).ToString($inv) } else { 'default' }
    $dirtyNote = if ($dirty) { ' (working tree has uncommitted changes)' } else { '' }

    $sb = [System.Text.StringBuilder]::new()
    [void]$sb.AppendLine("# ASTER Load Harness Report ($Label - $sha)")
    [void]$sb.AppendLine()
    [void]$sb.AppendLine("## Environment")
    [void]$sb.AppendLine()
    [void]$sb.AppendLine("- **Commit:** ``$fullSha``$dirtyNote")
    [void]$sb.AppendLine("- **CPU:** $cpu")
    [void]$sb.AppendLine("- **Hybrid CPU:** $hybridDisplay")
    [void]$sb.AppendLine("- **Process affinity:** $affinityDisplay (Docker containers unchanged)")
    [void]$sb.AppendLine("- **Power source / plan:** $powerSource / $powerPlan")
    [void]$sb.AppendLine("- **RAM:** $ram")
    [void]$sb.AppendLine("- **OS:** $osDesc ($osArch)")
    [void]$sb.AppendLine("- **.NET SDK / Runtime:** $sdkVersion (pinned: $pinnedSdk) / $frameworkDesc")
    [void]$sb.AppendLine("- **Docker Engine / Desktop:** $dockerVersion")
    [void]$sb.AppendLine("- **WSL2 Kernel:** $wslKernel")
    [void]$sb.AppendLine("- **Container limits:** 2 CPU (``NanoCPUs=2000000000``), 2 GiB RAM (``Memory=2147483648``; ``MSSQL_MEMORY_LIMIT_MB=1280`` for SQL Server); Ryuk enabled")
    [void]$sb.AppendLine("- **Knobs:** ``messages=$Messages``, ``warmup=$Warmup``, ``payload-bytes=$PayloadBytes``, ``producers=$Producers``, ``consumer-concurrency=$ConsumerConcurrency``, ``prefetch=$prefetchDisplay``, ``repeat=$Repeat``, ``publish-mode=$PublishMode``, ``batch-size=$BatchSize``, ``outbox-concurrency=$OutboxConcurrency``, ``outbox-batch=$OutboxBatch``, ``kafka-linger-ms=$lingerDisplay``, ``kafka-batch-bytes=$batchBytesDisplay``, ``kafka-compression=$KafkaCompression``, ``inbox-duplicates=$($InboxDuplicates.ToString('0.###', $inv))``, ``inbox-check=$InboxCheck``, ``affinity=$Affinity``, ``rabbit-publisher-channels=$pubChannelsDisplay``")
    if ($images.Count -gt 0) {
        [void]$sb.AppendLine("- **Container images (with digests):**")
        foreach ($img in $images) {
            [void]$sb.AppendLine("  - ``$img``")
        }
    }

    [void]$sb.AppendLine()
    [void]$sb.AppendLine("## Results Summary (Median and Min-Max)")
    [void]$sb.AppendLine()
    [void]$sb.AppendLine("| Scenario | Status | Passed | Msg/s median (min-max) | p50 ms (min-max) | p90 ms | p99 ms (min-max) | Max ms | Client CPU% | Alloc B/msg | Duplicates | Missing |")
    [void]$sb.AppendLine("|---|---|---:|---|---:|---:|---|---:|---:|---:|---:|---:|")

    $summaries = [System.Collections.Generic.List[object]]::new()
    $anyFailed = $anyMissingJsonl

    foreach ($sc in $selectedScenarios) {
        if ($skippedScenarios.Contains($sc)) {
            continue
        }
        $scRuns = @($allRuns | Where-Object { $_.scenario -eq $sc -or $_.scenario -eq "$sc-noconsumer" })
        $validRuns = @($scRuns | Where-Object { ($_.status -in @('PASSED', 'PASSED_NO_CONSUMER')) -and [int64]$_.missingMessages -eq 0 })
        $hasNoConsumer = @($scRuns | Where-Object { $_.status -eq 'PASSED_NO_CONSUMER' -or ($_.PSObject.Properties['noConsumer'] -and $_.PSObject.Properties['noConsumer'].Value -eq $true) }).Count -gt 0
        $allPassed = ($scRuns.Count -gt 0) -and ($validRuns.Count -eq $scRuns.Count)
        if (-not $allPassed) { $anyFailed = $true }

        $tpsVals = @($scRuns | ForEach-Object { [double]$_.messagesPerSecond })
        $p50Vals = @($scRuns | ForEach-Object { [double]$_.latencyP50Ms })
        $p90Vals = @($scRuns | ForEach-Object { [double]$_.latencyP90Ms })
        $p99Vals = @($scRuns | ForEach-Object { [double]$_.latencyP99Ms })
        $maxLat = if ($scRuns.Count -gt 0) { ($scRuns | ForEach-Object { [double]$_.latencyMaxMs } | Measure-Object -Maximum).Maximum } else { 0.0 }
        $cpuVals = @($scRuns | ForEach-Object { [double]$_.clientCpuPercent })
        $allocVals = @($scRuns | ForEach-Object { [double]$_.allocBytesPerMessage })
        $dupTotal = if ($scRuns.Count -gt 0) { ($scRuns | ForEach-Object { [int64]$_.duplicateMessages } | Measure-Object -Sum).Sum } else { 0L }
        $missTotal = if ($scRuns.Count -gt 0) { ($scRuns | ForEach-Object { [int64]$_.missingMessages } | Measure-Object -Sum).Sum } else { 0L }

        $tpsMed = if ($allPassed) { Get-Median $tpsVals } else { 0.0 }
        $tpsMin = if ($tpsVals.Count -gt 0) { ($tpsVals | Measure-Object -Minimum).Minimum } else { 0.0 }
        $tpsMax = if ($tpsVals.Count -gt 0) { ($tpsVals | Measure-Object -Maximum).Maximum } else { 0.0 }
        $p50Med = Get-Median $p50Vals
        $p50Min = if ($p50Vals.Count -gt 0) { ($p50Vals | Measure-Object -Minimum).Minimum } else { 0.0 }
        $p50Max = if ($p50Vals.Count -gt 0) { ($p50Vals | Measure-Object -Maximum).Maximum } else { 0.0 }
        $p90Med = Get-Median $p90Vals
        $p99Med = Get-Median $p99Vals
        $p99Min = if ($p99Vals.Count -gt 0) { ($p99Vals | Measure-Object -Minimum).Minimum } else { 0.0 }
        $p99Max = if ($p99Vals.Count -gt 0) { ($p99Vals | Measure-Object -Maximum).Maximum } else { 0.0 }
        $cpuMed = Get-Median $cpuVals
        $allocMed = Get-Median $allocVals

        $statusText = if ($allPassed) { if ($hasNoConsumer) { 'PASSED_NO_CONSUMER' } else { 'PASSED' } } else { 'FAILED' }
        $tpsCell = if ($allPassed) {
            [string]::Format($inv, "{0:F1} ({1:F1}-{2:F1})", $tpsMed, $tpsMin, $tpsMax)
        }
        else { 'n/a' }

        [void]$sb.AppendLine([string]::Format(
            $inv,
            "| ``{0}`` | {1} | {2}/{3} | {4} | {5:F2} ({6:F2}-{7:F2}) | {8:F2} | {9:F2} ({10:F2}-{11:F2}) | {12:F2} | {13:F1} | {14:F0} | {15} | {16} |",
            $sc, $statusText, $validRuns.Count, $scRuns.Count, $tpsCell,
            $p50Med, $p50Min, $p50Max, $p90Med, $p99Med, $p99Min, $p99Max,
            $maxLat, $cpuMed, $allocMed, $dupTotal, $missTotal))

        $summaries.Add([ordered]@{
            scenario = $sc
            status = $statusText
            passedRuns = $validRuns.Count
            totalRuns = $scRuns.Count
            medianMsgPerSec = $tpsMed
            minMsgPerSec = $tpsMin
            maxMsgPerSec = $tpsMax
            medianP50Ms = $p50Med
            medianP90Ms = $p90Med
            medianP99Ms = $p99Med
            maxLatencyMs = $maxLat
            medianClientCpuPercent = $cpuMed
            medianAllocBytesPerMessage = $allocMed
            totalDuplicates = $dupTotal
            totalMissing = $missTotal
        })
    }

    [void]$sb.AppendLine()
    [void]$sb.AppendLine("## Per-Run Results")
    [void]$sb.AppendLine()
    [void]$sb.AppendLine("| Scenario | Run | Status | Expected | Received | Duplicates | Missing | Msg/s | p50 (ms) | p90 (ms) | p99 (ms) | Max (ms) | Client CPU% | Alloc (B/msg) |")
    [void]$sb.AppendLine("|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")

    foreach ($r in $allRuns) {
        $rOk = ($r.status -in @('PASSED', 'PASSED_NO_CONSUMER')) -and ([int64]$r.missingMessages -eq 0)
        $rStatus = if ($r.PSObject.Properties['status'] -and -not [string]::IsNullOrWhiteSpace([string]$r.status)) { [string]$r.status } elseif ($rOk) { 'PASSED' } else { 'FAILED' }
        $rTps = if ($rOk) { [string]::Format($inv, "{0:F1}", [double]$r.messagesPerSecond) } else { 'n/a' }
        [void]$sb.AppendLine([string]::Format(
            $inv,
            "| ``{0}`` | {1} | {2} | {3} | {4} | {5} | {6} | {7} | {8:F2} | {9:F2} | {10:F2} | {11:F2} | {12:F1} | {13:F0} |",
            $r.scenario, $r.runIndex, $rStatus, $r.expectedMessages, $r.uniqueReceivedMessages,
            $r.duplicateMessages, $r.missingMessages, $rTps,
            [double]$r.latencyP50Ms, [double]$r.latencyP90Ms, [double]$r.latencyP99Ms,
            [double]$r.latencyMaxMs, [double]$r.clientCpuPercent, [double]$r.allocBytesPerMessage))
    }

    if ($scenarioErrors.Count -gt 0) {
        [void]$sb.AppendLine()
        [void]$sb.AppendLine("## Errors")
        [void]$sb.AppendLine()
        foreach ($se in $scenarioErrors) {
            [void]$sb.AppendLine("- $(Scrub-LocalPaths $se $repoRoot)")
        }
    }

    [void]$sb.AppendLine()
    [void]$sb.AppendLine("## Limits")
    [void]$sb.AppendLine()
    [void]$sb.AppendLine("- Measured on a single laptop with Docker Desktop (VM/WSL2); client and broker share the same host and virtual network.")
    [void]$sb.AppendLine("- Broker and database container CPU usage is not reported by Testcontainers (client process CPU% only).")
    [void]$sb.AppendLine("- Process affinity is applied after startup; .NET ThreadPool sizing reflects the startup logical processor count (``Environment.ProcessorCount``).")
    [void]$sb.AppendLine("- Numbers are not production capacity claims; compare only before/after runs on the same machine and configuration.")
    [void]$sb.AppendLine()
    [void]$sb.AppendLine("## Reproduce")
    [void]$sb.AppendLine()
    [void]$sb.AppendLine("``````powershell")
    [void]$sb.AppendLine($reproCmd)
    [void]$sb.AppendLine("``````")
    [void]$sb.AppendLine()
    [void]$sb.AppendLine("Underlying scenario commands:")
    [void]$sb.AppendLine()
    [void]$sb.AppendLine("``````powershell")
    foreach ($rc in $runCommands) {
        [void]$sb.AppendLine($rc)
    }
    [void]$sb.AppendLine("``````")

    Set-Content -Path $OutputPath -Value $sb.ToString() -Encoding utf8NoBOM

    $jsonSummary = [ordered]@{
        commit = $fullSha
        label = $Label
        environment = [ordered]@{
            cpu = $cpu
            isHybridCpu = $isHybridCpu
            affinity = $affinityDisplay
            powerSource = $powerSource
            powerPlan = $powerPlan
            ram = $ram
            os = "$osDesc ($osArch)"
            dotnetSdk = $sdkVersion
            runtime = $frameworkDesc
            dockerVersion = $dockerVersion
            wsl2Kernel = $wslKernel
            images = $images
        }
        summaries = $summaries
        runs = $allRuns
    } | ConvertTo-Json -Depth 6
    Set-Content -Path (Join-Path $ArtifactsDir 'summary.json') -Value $jsonSummary -Encoding utf8NoBOM

    Write-Host "Load Markdown report: $OutputPath"
    Write-Host "Load raw artifacts:   $ArtifactsDir"

    if ($hasParamError -or $scenarioExitFailure -eq 2) {
        exit 2
    }
    if ($anyMissingJsonl -or $scenarioExitFailure -eq 3) {
        exit 3
    }
    if ($anyFailed -or $scenarioExitFailure -ne 0) {
        exit 1
    }
    exit 0
}
finally {
    Pop-Location
}
