#requires -Version 7.0
<#
.SYNOPSIS
    Runs ASTER integration test suites sequentially per project and per target framework (tech-design-p6-p9 §R1.16).
.DESCRIPTION
    Executes RabbitMQ, Kafka, and SqlServer integration test projects sequentially one project and one TFM at a time
    (avoiding Docker resource contention and fixture collisions).
    By default excludes Category=Disruptive tests (--filter Category!=Disruptive).
    Pass -Disruptive to run only Category=Disruptive tests in an isolated pass.
    Supports -WhatIf to print the exact command list without running tests.
.PARAMETER TargetFrameworks
    Target frameworks to test sequentially. Defaults to @('net8.0', 'net10.0', 'net11.0').
.PARAMETER Projects
    Integration projects to run: 'All' or one or more of 'RabbitMQ', 'Kafka', 'SqlServer'. Defaults to @('All').
.PARAMETER Configuration
    Build configuration ('Release' or 'Debug'). Defaults to 'Release'.
.PARAMETER Disruptive
    Runs only disruptive tests (--filter Category=Disruptive) instead of standard tests (--filter Category!=Disruptive).
.PARAMETER NoBuild
    Forwards --no-build to dotnet test.
#>
[CmdletBinding(SupportsShouldProcess = $true)]
param(
    [ValidateSet('net8.0', 'net10.0', 'net11.0')]
    [string[]] $TargetFrameworks = @('net8.0', 'net10.0', 'net11.0'),

    [ValidateSet('All', 'RabbitMQ', 'Kafka', 'SqlServer', 'PostgreSql', 'MongoDb', 'Redis')]
    [string[]] $Projects = @('All'),

    [ValidateSet('Release', 'Debug')]
    [string] $Configuration = 'Release',

    [switch] $Disruptive,

    [switch] $NoBuild
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..' '..')).Path

$catalog = [ordered]@{
    RabbitMQ   = 'tests/Integration/RabbitMQ/Aster.Messaging.Transport.RabbitMQ.IntegrationTests/Aster.Messaging.Transport.RabbitMQ.IntegrationTests.csproj'
    Kafka      = 'tests/Integration/Kafka/Aster.Messaging.Transport.Kafka.IntegrationTests/Aster.Messaging.Transport.Kafka.IntegrationTests.csproj'
    SqlServer  = 'tests/Integration/SqlServer/Aster.Messaging.Persistence.SqlServer.IntegrationTests/Aster.Messaging.Persistence.SqlServer.IntegrationTests.csproj'
    PostgreSql = 'tests/Integration/PostgreSql/Aster.Messaging.Persistence.PostgreSql.IntegrationTests/Aster.Messaging.Persistence.PostgreSql.IntegrationTests.csproj'
    MongoDb    = 'tests/Integration/MongoDb/Aster.Messaging.Persistence.MongoDb.IntegrationTests/Aster.Messaging.Persistence.MongoDb.IntegrationTests.csproj'
    Redis      = 'tests/Integration/Redis/Aster.Messaging.Transport.Redis.IntegrationTests/Aster.Messaging.Transport.Redis.IntegrationTests.csproj'
}

$selectedKeys = if ($Projects -contains 'All') {
    @($catalog.Keys)
}
else {
    @($catalog.Keys | Where-Object { $Projects -contains $_ })
}

$filter = if ($Disruptive) { 'Category=Disruptive' } else { 'Category!=Disruptive' }
$failures = [System.Collections.Generic.List[string]]::new()

$hadMemoryEnv = Test-Path Env:MSSQL_MEMORY_LIMIT_MB
$priorMemoryEnv = if ($hadMemoryEnv) { $env:MSSQL_MEMORY_LIMIT_MB } else { $null }

Push-Location $repoRoot
try {
    if (-not $hadMemoryEnv -and -not $WhatIfPreference) {
        $env:MSSQL_MEMORY_LIMIT_MB = '2048'
    }

    $needsSampleBuild = ($selectedKeys -contains 'SqlServer') -and
        (-not $Disruptive) -and
        (-not $NoBuild) -and
        (($TargetFrameworks -contains 'net10.0') -or ($TargetFrameworks -contains 'net11.0'))

    if ($needsSampleBuild) {
        $sampleProject = 'samples/ModularMonolith.Sample/ModularMonolith.Sample.csproj'
        $fullSampleProject = Join-Path $repoRoot $sampleProject
        if (-not (Test-Path $fullSampleProject)) {
            throw "Sample project not found: ./$sampleProject"
        }

        $sampleArgs = @('build', $sampleProject, '-c', $Configuration)
        $sampleDisplayCmd = 'dotnet ' + ($sampleArgs -join ' ')

        if ($PSCmdlet.ShouldProcess($sampleDisplayCmd, 'Build ModularMonolith.Sample for SqlServer integration tests')) {
            Write-Host "=== [Sample] $sampleDisplayCmd ==="
            & dotnet @sampleArgs
            if ($LASTEXITCODE -ne 0) {
                throw "Sample build failed with exit code $LASTEXITCODE."
            }
        }
        else {
            Write-Output $sampleDisplayCmd
        }
    }

    foreach ($key in $selectedKeys) {
        $relProject = $catalog[$key]
        $fullProject = Join-Path $repoRoot $relProject
        if (-not (Test-Path $fullProject)) {
            throw "Integration test project not found: ./$relProject"
        }

        foreach ($tfm in $TargetFrameworks) {
            $testArgs = [System.Collections.Generic.List[string]]@(
                'test', $relProject, '-c', $Configuration, '-f', $tfm, '--filter', $filter
            )
            if ($NoBuild) {
                $testArgs.Add('--no-build')
            }
            $displayCmd = 'dotnet ' + ($testArgs -join ' ')

            if ($PSCmdlet.ShouldProcess($displayCmd, "Run $key integration tests ($tfm)")) {
                Write-Host "=== [$key | $tfm] $displayCmd ==="
                & dotnet @testArgs
                if ($LASTEXITCODE -ne 0) {
                    $failures.Add("$key ($tfm) exited with code $LASTEXITCODE")
                }
            }
            else {
                # Under -WhatIf, also emit the exact command list to stdout for inspection/automation.
                Write-Output $displayCmd
            }
        }
    }

    if ($failures.Count -gt 0) {
        Write-Error ("Integration test failures:`n - " + ($failures -join "`n - "))
        exit 1
    }
}
finally {
    if (-not $hadMemoryEnv) {
        Remove-Item Env:MSSQL_MEMORY_LIMIT_MB -WhatIf:$false -Confirm:$false -ErrorAction SilentlyContinue
    }
    else {
        $env:MSSQL_MEMORY_LIMIT_MB = $priorMemoryEnv
    }
    Pop-Location
}
