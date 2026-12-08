#requires -Version 7.0
<#
.SYNOPSIS
    End-to-end NuGet package smoke test across floor SDK 9.0.300 (net8.0) and ceiling SDK 11.0.100 (net10.0).
.DESCRIPTION
    Implements test-plan-p6-p9 §R1 Q3 (PackageSmoke_Floor_Sdk9_0_300_And_Ceiling_Sdk11):
    - Packs src/ packages to a temporary local feed inside artifacts/package-smoke/ (unless -SkipPack uses artifacts/).
    - Verifies source generator packages emit analyzers/dotnet/cs/*.dll and contain no lib/ folder.
    - Creates isolated external consumer projects (outside repo CPM/props via empty Directory.Build.props/.targets)
      with TreatWarningsAsErrors=true using Aster.Mediator, Aster.Mediator.SourceGenerator, Aster.Mapping, and
      Aster.Mapping.SourceGenerator.
    - Selects SDKs via temporary global.json (9.0.300 for net8.0; 11.0.100 for net10.0), builds, runs, and asserts results.
.PARAMETER Configuration
    Build configuration ('Release' or 'Debug'). Defaults to 'Release'.
.PARAMETER Version
    Optional SemVer 2.0 package version override. Defaults to <Version> in Directory.Build.props.
.PARAMETER Target
    Which SDK/TFM scenarios to run: 'all' (both), 'floor' (9.0.300/net8.0), or 'ceiling' (11.0.100/net10.0).
.PARAMETER SkipPack
    Reuses already-packed packages in ./artifacts/ instead of running dotnet pack.
#>
[CmdletBinding()]
param(
    [ValidateSet('Release', 'Debug')]
    [string] $Configuration = 'Release',

    [ValidatePattern('^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-((0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)(\.(0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*))*))?$')]
    [string] $Version,

    [ValidateSet('all', 'floor', 'ceiling')]
    [string] $Target = 'all',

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
    [xml]$xml = Get-Content -Path $PropsPath -Raw
    $verNode = $xml.SelectSingleNode('/Project/PropertyGroup/Version')
    if (-not $verNode -or [string]::IsNullOrWhiteSpace($verNode.InnerText)) {
        throw "Unable to read <Version> from ./Directory.Build.props"
    }
    return $verNode.InnerText.Trim()
}

function Get-ExpectedPackageUrls {
    param([string] $SrcPropsPath)
    if (-not (Test-Path $SrcPropsPath)) {
        throw "Unable to find ./src/Directory.Build.props"
    }
    [xml]$xml = Get-Content -Path $SrcPropsPath -Raw
    $projectUrlNode = $xml.SelectSingleNode('/Project/PropertyGroup/PackageProjectUrl')
    $repoUrlNode = $xml.SelectSingleNode('/Project/PropertyGroup/RepositoryUrl')
    if (-not $projectUrlNode -or [string]::IsNullOrWhiteSpace($projectUrlNode.InnerText)) {
        throw "Unable to read <PackageProjectUrl> from ./src/Directory.Build.props"
    }
    if (-not $repoUrlNode -or [string]::IsNullOrWhiteSpace($repoUrlNode.InnerText)) {
        throw "Unable to read <RepositoryUrl> from ./src/Directory.Build.props"
    }
    return [pscustomobject]@{
        PackageProjectUrl = $projectUrlNode.InnerText.Trim()
        RepositoryUrl     = $repoUrlNode.InnerText.Trim()
    }
}

function Assert-PackageMetadataAndBranding {
    param(
        [System.IO.Compression.ZipArchive] $Zip,
        [string] $PackageName,
        [string[]] $Entries,
        [pscustomobject] $ExpectedUrls
    )

    foreach ($reqFile in @('icon.png', 'README.md', 'LICENSE', 'NOTICE')) {
        if ($Entries -cnotcontains $reqFile) {
            throw "Package '$PackageName' is missing $reqFile."
        }
    }

    $readmeEntry = $Zip.Entries | Where-Object { $_.FullName.Replace('\', '/') -eq 'README.md' } | Select-Object -First 1
    if (-not $readmeEntry) {
        throw "Package '$PackageName' is missing README.md entry."
    }
    $readmeReader = [System.IO.StreamReader]::new($readmeEntry.Open())
    try {
        $readmeText = $readmeReader.ReadToEnd()
    }
    finally {
        $readmeReader.Dispose()
    }
    if ([string]::IsNullOrWhiteSpace($readmeText)) {
        throw "Package '$PackageName' has an empty README.md."
    }
    foreach ($linkMatch in [regex]::Matches($readmeText, '\[[^\]]+\]\((?<url>[^)]+)\)')) {
        $url = $linkMatch.Groups['url'].Value.Trim()
        if (-not ($url.StartsWith('https://', [StringComparison]::OrdinalIgnoreCase) -or $url.StartsWith('#'))) {
            throw "Package '$PackageName' README.md contains relative/non-HTTPS link '$url' that will break on nuget.org."
        }
    }

    $nuspecEntry = $Zip.Entries | Where-Object { $_.FullName -notlike '*/*' -and $_.FullName.EndsWith('.nuspec', [StringComparison]::OrdinalIgnoreCase) } | Select-Object -First 1
    if (-not $nuspecEntry) {
        throw "Package '$PackageName' is missing root .nuspec."
    }
    $reader = [System.IO.StreamReader]::new($nuspecEntry.Open())
    try {
        [xml]$nuspec = $reader.ReadToEnd()
    }
    finally {
        $reader.Dispose()
    }

    $licenseNode = $nuspec.SelectSingleNode('//*[local-name()="metadata"]/*[local-name()="license"]')
    if (-not $licenseNode -or $licenseNode.GetAttribute('type') -ne 'expression' -or $licenseNode.InnerText.Trim() -ne 'Apache-2.0') {
        throw "Package '$PackageName' .nuspec must declare <license type=""expression"">Apache-2.0</license>."
    }

    $iconNode = $nuspec.SelectSingleNode('//*[local-name()="metadata"]/*[local-name()="icon"]')
    if (-not $iconNode -or $iconNode.InnerText.Trim() -ne 'icon.png') {
        throw "Package '$PackageName' .nuspec must declare <icon>icon.png</icon>."
    }

    $readmeNode = $nuspec.SelectSingleNode('//*[local-name()="metadata"]/*[local-name()="readme"]')
    if (-not $readmeNode -or $readmeNode.InnerText.Trim() -ne 'README.md') {
        throw "Package '$PackageName' .nuspec must declare <readme>README.md</readme>."
    }

    $projectUrlNode = $nuspec.SelectSingleNode('//*[local-name()="metadata"]/*[local-name()="projectUrl"]')
    if (-not $projectUrlNode -or $projectUrlNode.InnerText.Trim() -ne $ExpectedUrls.PackageProjectUrl) {
        throw "Package '$PackageName' .nuspec must declare <projectUrl>$($ExpectedUrls.PackageProjectUrl)</projectUrl>."
    }

    $repoNode = $nuspec.SelectSingleNode('//*[local-name()="metadata"]/*[local-name()="repository"]')
    if (-not $repoNode) {
        throw "Package '$PackageName' .nuspec is missing <repository>."
    }
    $repoType = $repoNode.GetAttribute('type')
    $repoUrl = $repoNode.GetAttribute('url')
    $repoCommit = $repoNode.GetAttribute('commit')
    if ($repoType -ne 'git' -or $repoUrl -ne $ExpectedUrls.RepositoryUrl -or $repoCommit -notmatch '^[0-9a-f]{40}$') {
        throw "Package '$PackageName' .nuspec <repository> must declare type='git', url='$($ExpectedUrls.RepositoryUrl)', and 40-char hex commit (got type='$repoType', url='$repoUrl', commit='$repoCommit')."
    }

    $descNode = $nuspec.SelectSingleNode('//*[local-name()="metadata"]/*[local-name()="description"]')
    if (-not $descNode -or [string]::IsNullOrWhiteSpace($descNode.InnerText)) {
        throw "Package '$PackageName' .nuspec is missing <description>."
    }

    $tagsNode = $nuspec.SelectSingleNode('//*[local-name()="metadata"]/*[local-name()="tags"]')
    $tags = if ($tagsNode) { @($tagsNode.InnerText.Trim() -split '\s+' | Where-Object { $_ }) } else { @() }
    if ($tags -notcontains 'aster' -or $tags -notcontains 'dotnet') {
        throw "Package '$PackageName' .nuspec <tags> must include common tags 'aster' and 'dotnet'."
    }

    return $nuspec
}

function Assert-GeneratorPackageLayout {
    param(
        [string] $PackagePath,
        [pscustomobject] $ExpectedUrls
    )
    $pkgName = Split-Path $PackagePath -Leaf
    $zip = [System.IO.Compression.ZipFile]::OpenRead($PackagePath)
    try {
        $entries = @($zip.Entries | ForEach-Object { $_.FullName.Replace('\', '/') })
        $hasLib = @($entries | Where-Object { $_.StartsWith('lib/', [StringComparison]::OrdinalIgnoreCase) }).Count -gt 0
        $hasAnalyzer = @($entries | Where-Object { $_ -like 'analyzers/dotnet/cs/*.dll' }).Count -gt 0
        if ($hasLib) {
            throw "Generator package '$pkgName' unexpectedly contains a lib/ folder."
        }
        if (-not $hasAnalyzer) {
            throw "Generator package '$pkgName' is missing analyzers/dotnet/cs/*.dll."
        }
        $null = Assert-PackageMetadataAndBranding -Zip $zip -PackageName $pkgName -Entries $entries -ExpectedUrls $ExpectedUrls
    }
    finally {
        $zip.Dispose()
    }
}

function Assert-StandardPackageLayout {
    param(
        [string] $PackagePath,
        [string] $AssemblyName,
        [pscustomobject] $ExpectedUrls,
        [string[]] $RequiredDependencies = @(),
        [string[]] $ForbiddenDependencyPrefixes = @()
    )
    $pkgName = Split-Path $PackagePath -Leaf
    $zip = [System.IO.Compression.ZipFile]::OpenRead($PackagePath)
    try {
        $entries = @($zip.Entries | ForEach-Object { $_.FullName.Replace('\', '/') })
        foreach ($tfm in @('net8.0', 'net10.0', 'net11.0')) {
            if ($entries -notcontains "lib/$tfm/$AssemblyName.dll") {
                throw "Package '$pkgName' is missing lib/$tfm/$AssemblyName.dll."
            }
            if ($entries -notcontains "lib/$tfm/$AssemblyName.xml") {
                throw "Package '$pkgName' is missing lib/$tfm/$AssemblyName.xml."
            }
        }
        $nuspec = Assert-PackageMetadataAndBranding -Zip $zip -PackageName $pkgName -Entries $entries -ExpectedUrls $ExpectedUrls

        $depIds = @($nuspec.SelectNodes('//*[local-name()="dependencies"]//*[local-name()="dependency"]') | ForEach-Object { $_.GetAttribute('id') })
        foreach ($forbidden in $depIds) {
            foreach ($prefix in $ForbiddenDependencyPrefixes) {
                if ($forbidden.StartsWith($prefix, [StringComparison]::OrdinalIgnoreCase)) {
                    throw "Package '$pkgName' unexpectedly depends on forbidden package '$forbidden'."
                }
            }
        }
        foreach ($requiredDep in $RequiredDependencies) {
            if ($depIds -notcontains $requiredDep) {
                throw "Package '$pkgName' is missing expected dependency '$requiredDep' in .nuspec."
            }
        }
    }
    finally {
        $zip.Dispose()
    }
}

function Assert-PersistencePackageLayout {
    param(
        [string] $PackagePath,
        [pscustomobject] $ExpectedUrls
    )
    Assert-StandardPackageLayout `
        -PackagePath $PackagePath `
        -AssemblyName 'Aster.Messaging.Persistence' `
        -ExpectedUrls $ExpectedUrls `
        -RequiredDependencies @('Aster.Messaging', 'Aster.Messaging.Persistence.Abstractions') `
        -ForbiddenDependencyPrefixes @('Microsoft.EntityFrameworkCore', 'Aster.Messaging.Persistence.EFCore')
}

function Get-LocalNuGetGlobalPackagesFolder {
    $out = & dotnet nuget locals global-packages --list 2>$null
    if ($LASTEXITCODE -eq 0 -and $out) {
        foreach ($line in $out) {
            if ($line -match 'global-packages:\s*(.+)$') {
                $candidate = $Matches[1].Trim()
                if (Test-Path $candidate) { return $candidate }
            }
        }
    }
    return $null
}

Push-Location $repoRoot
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

    $installedSdks = @(& dotnet --list-sdks | ForEach-Object { ($_ -split '\s+')[0].Trim() })
    if ($LASTEXITCODE -ne 0 -or $installedSdks.Count -eq 0) {
        throw "Unable to list installed .NET SDKs."
    }

    $artifactsDir = Join-Path $repoRoot 'artifacts'
    $smokeRoot = Join-Path $artifactsDir 'package-smoke'
    $feedDir = if ($SkipPack) { $artifactsDir } else { Join-Path $smokeRoot 'feed' }
    $packagesDir = Join-Path $smokeRoot 'packages'

    New-Item -ItemType Directory -Force -Path $smokeRoot | Out-Null
    New-Item -ItemType Directory -Force -Path $packagesDir | Out-Null

    # Isolate MSBuild and EditorConfig inside artifacts/package-smoke/ from repo root configuration.
    Set-Content -Path (Join-Path $smokeRoot 'Directory.Build.props') -Value '<Project />' -Encoding utf8NoBOM
    Set-Content -Path (Join-Path $smokeRoot 'Directory.Build.targets') -Value '<Project />' -Encoding utf8NoBOM
    Set-Content -Path (Join-Path $smokeRoot '.editorconfig') -Value "root = true`n" -Encoding utf8NoBOM

    if (-not $SkipPack) {
        if (Test-Path $feedDir) {
            Remove-Item -Path $feedDir -Recurse -Force
        }
        New-Item -ItemType Directory -Force -Path $feedDir | Out-Null

        $packArgs = [System.Collections.Generic.List[string]]@('pack', 'Aster.slnx', '-c', $Configuration, '-o', $feedDir)
        if ($PSBoundParameters.ContainsKey('Version') -and -not [string]::IsNullOrWhiteSpace($Version)) {
            $packArgs.Add("-p:Version=$resolvedVersion")
        }
        Write-Host "Packing ./Aster.slnx ($Configuration, version $resolvedVersion) to ./artifacts/package-smoke/feed ..."
        $packOut = & dotnet @packArgs 2>&1
        $packExit = $LASTEXITCODE
        if ($packOut) {
            $packOut | ForEach-Object { Write-Host (Format-SafePath -Text ([string]$_)) }
        }
        if ($packExit -ne 0) {
            throw "dotnet pack failed with exit code $packExit."
        }
    }

    $expectedUrls = Get-ExpectedPackageUrls -SrcPropsPath (Join-Path (Join-Path $repoRoot 'src') 'Directory.Build.props')
    $validatedPaths = [System.Collections.Generic.HashSet[string]]::new([StringComparer]::OrdinalIgnoreCase)
    foreach ($pkgId in @(
            'Aster.Mediator',
            'Aster.Mediator.SourceGenerator',
            'Aster.Mapping',
            'Aster.Mapping.SourceGenerator',
            'Aster.Messaging.Persistence',
            'Aster.Messaging.Persistence.PostgreSql',
            'Aster.Messaging.Persistence.MongoDb',
            'Aster.Messaging.Transport.Redis',
            'Aster.Messaging.Serialization.NewtonsoftJson')) {
        $pkgPath = Join-Path $feedDir "$pkgId.$resolvedVersion.nupkg"
        if (-not (Test-Path $pkgPath)) {
            throw "Required package '$pkgId.$resolvedVersion.nupkg' not found in feed."
        }
        $null = $validatedPaths.Add($pkgPath)
        if ($pkgId -like '*.SourceGenerator') {
            Assert-GeneratorPackageLayout -PackagePath $pkgPath -ExpectedUrls $expectedUrls
        }
        elseif ($pkgId -in @('Aster.Mediator', 'Aster.Mapping')) {
            Assert-StandardPackageLayout -PackagePath $pkgPath -AssemblyName $pkgId -ExpectedUrls $expectedUrls
        }
        elseif ($pkgId -eq 'Aster.Messaging.Persistence') {
            Assert-PersistencePackageLayout -PackagePath $pkgPath -ExpectedUrls $expectedUrls
        }
        elseif ($pkgId -eq 'Aster.Messaging.Persistence.PostgreSql') {
            Assert-StandardPackageLayout -PackagePath $pkgPath -AssemblyName $pkgId -ExpectedUrls $expectedUrls -RequiredDependencies @('Aster.Messaging.Persistence.EFCore', 'Npgsql.EntityFrameworkCore.PostgreSQL')
        }
        elseif ($pkgId -eq 'Aster.Messaging.Persistence.MongoDb') {
            Assert-StandardPackageLayout -PackagePath $pkgPath -AssemblyName $pkgId -ExpectedUrls $expectedUrls -RequiredDependencies @('Aster.Messaging.Persistence', 'MongoDB.Driver') -ForbiddenDependencyPrefixes @('Microsoft.EntityFrameworkCore', 'Aster.Messaging.Persistence.EFCore')
        }
        elseif ($pkgId -eq 'Aster.Messaging.Transport.Redis') {
            Assert-StandardPackageLayout -PackagePath $pkgPath -AssemblyName $pkgId -ExpectedUrls $expectedUrls -RequiredDependencies @('Aster.Messaging.Transport.Abstractions', 'StackExchange.Redis')
        }
        elseif ($pkgId -eq 'Aster.Messaging.Serialization.NewtonsoftJson') {
            Assert-StandardPackageLayout -PackagePath $pkgPath -AssemblyName $pkgId -ExpectedUrls $expectedUrls -RequiredDependencies @('Aster.Messaging', 'Newtonsoft.Json')
        }
    }

    # Validate metadata, icon, license, readme, and layout on every remaining packed Aster.* package in the feed.
    foreach ($nupkg in (Get-ChildItem -Path $feedDir -Filter "Aster.*.$resolvedVersion.nupkg" -File | Sort-Object Name)) {
        if ($validatedPaths.Contains($nupkg.FullName)) {
            continue
        }
        $stem = $nupkg.Name -replace ('\.' + [regex]::Escape($resolvedVersion) + '\.nupkg$'), ''
        if ($stem -like '*.SourceGenerator') {
            Assert-GeneratorPackageLayout -PackagePath $nupkg.FullName -ExpectedUrls $expectedUrls
        }
        else {
            Assert-StandardPackageLayout -PackagePath $nupkg.FullName -AssemblyName $stem -ExpectedUrls $expectedUrls
        }
    }

    # Clear cached aster.* packages from smoke package cache so each run resolves freshly packed .nupkg files.
    Get-ChildItem -Path $packagesDir -Directory -Filter 'aster.*' -ErrorAction SilentlyContinue |
        Remove-Item -Recurse -Force

    $localGlobalPackages = Get-LocalNuGetGlobalPackagesFolder

    $scenarios = @()
    if ($Target -in @('all', 'floor')) {
        $scenarios += [pscustomobject]@{
            Name              = 'floor-sdk9-net8'
            SdkVersion        = '9.0.300'
            SdkMajorPrefix    = '9.0.'
            TargetFramework   = 'net8.0'
            DiPackageVersion  = '8.0.1'
        }
    }
    if ($Target -in @('all', 'ceiling')) {
        $scenarios += [pscustomobject]@{
            Name              = 'ceiling-sdk11-net10'
            SdkVersion        = '11.0.100'
            SdkMajorPrefix    = '11.0.'
            TargetFramework   = 'net10.0'
            DiPackageVersion  = '10.0.15'
        }
    }

    foreach ($s in $scenarios) {
        $hasMatchingSdk = @($installedSdks | Where-Object { $_.StartsWith($s.SdkMajorPrefix, [StringComparison]::Ordinal) }).Count -gt 0
        if (-not $hasMatchingSdk) {
            throw "Required SDK matching '$($s.SdkMajorPrefix)*' (baseline $($s.SdkVersion)) is not installed. Installed: $($installedSdks -join ', ')"
        }
    }

    $programCs = @'
using System.Reflection;
using Aster.Mapping;
using Aster.Mediator;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

var services = new ServiceCollection();
services.AddAsterMediator(options =>
{
    options.RegisterServicesFromAssemblyContaining<SmokeCommand>();
    options.AddOpenBehavior(typeof(SmokeCountingBehavior<,>));
});
services.AddAsterMapping(config =>
{
    SmokeMappings.RegisterAsterMappings(config);
});
services.AddAsterOutboxDispatcher(options =>
{
    options.Enabled = false;
    options.BatchSize = 25;
});

using var provider = services.BuildServiceProvider();
using var scope = provider.CreateScope();

var assembly = typeof(SmokeCommand).Assembly;
var moduleAttr = assembly.GetCustomAttribute<AsterGeneratedMediatorModuleAttribute>();
if (moduleAttr is null)
{
    throw new InvalidOperationException("Expected Aster.Mediator.SourceGenerator to emit AsterGeneratedMediatorModuleAttribute.");
}

var sender = scope.ServiceProvider.GetRequiredService<ISender>();
var publisher = scope.ServiceProvider.GetRequiredService<IPublisher>();
var tracker = scope.ServiceProvider.GetRequiredService<SmokeTracker>();

var sum = await sender.Send(new SmokeCommand(40)).ConfigureAwait(false);
if (sum != 42 || tracker.BehaviorCalls != 1)
{
    throw new InvalidOperationException($"Mediator Send failed: sum={sum}, behaviorCalls={tracker.BehaviorCalls}");
}

await publisher.Publish(new SmokeNotification(7)).ConfigureAwait(false);
if (tracker.NotificationTotal != 7)
{
    throw new InvalidOperationException($"Mediator Publish failed: notificationTotal={tracker.NotificationTotal}");
}

var source = new SmokeOrder
{
    Id = 101,
    CustomerName = "Ada",
    Status = SmokeStatus.Active,
    Address = new SmokeAddress { City = "Zurich" },
    IgnoredSource = "secret-must-not-copy",
};

var direct = SmokeMappings.ToDto(source);
if (direct.Id != 101 || direct.Name != "Ada" || direct.Status != "Active" || direct.Address.City != "Zurich" || direct.Internal != "default")
{
    throw new InvalidOperationException("Direct generated mapping assertion failed.");
}

var intoTarget = new SmokeOrderDto { Internal = "keep" };
SmokeMappings.ToDto(source, intoTarget);
if (intoTarget.Internal != "keep" || intoTarget.Name != "Ada")
{
    throw new InvalidOperationException("Generated map-into assertion failed.");
}

var mapper = scope.ServiceProvider.GetRequiredService<IMapper>();
var viaDi = mapper.Map<SmokeOrder, SmokeOrderDto>(source);
if (viaDi.Id != 101 || viaDi.Name != "Ada" || viaDi.Status != "Active" || viaDi.Address.City != "Zurich")
{
    throw new InvalidOperationException("DI IMapper generated mapping assertion failed.");
}

var dispatcherOpts = scope.ServiceProvider.GetRequiredService<IOptions<OutboxDispatcherOptions>>().Value;
if (dispatcherOpts.Enabled || dispatcherOpts.BatchSize != 25)
{
    throw new InvalidOperationException("OutboxDispatcherOptions smoke assertion failed.");
}

Console.WriteLine($"Package smoke PASS on {Environment.Version}: Mediator={sum}, Mapping={viaDi.Name}/{viaDi.Status}, PersistenceBatchSize={dispatcherOpts.BatchSize}");

public sealed class SmokeTracker
{
    public int BehaviorCalls { get; set; }
    public int NotificationTotal { get; set; }
}

public sealed record SmokeCommand(int Value) : IRequest<int>;

public sealed class SmokeCommandHandler : IRequestHandler<SmokeCommand, int>
{
    public Task<int> Handle(SmokeCommand request, CancellationToken ct) => Task.FromResult(request.Value + 1);
}

public sealed class SmokeCountingBehavior<TRequest, TResponse>(SmokeTracker tracker)
    : IPipelineBehavior<TRequest, TResponse>
    where TRequest : IRequest<TResponse>
{
    public async Task<TResponse> Handle(
        TRequest request,
        RequestHandlerDelegate<TResponse> next,
        CancellationToken ct)
    {
        tracker.BehaviorCalls++;
        var result = await next().ConfigureAwait(false);
        if (result is int n)
        {
            return (TResponse)(object)(n + 1);
        }
        return result;
    }
}

public sealed record SmokeNotification(int Delta) : INotification;

public sealed class SmokeNotificationHandler(SmokeTracker tracker) : INotificationHandler<SmokeNotification>
{
    public Task Handle(SmokeNotification notification, CancellationToken ct)
    {
        tracker.NotificationTotal += notification.Delta;
        return Task.CompletedTask;
    }
}

public enum SmokeStatus
{
    Draft,
    Active,
}

public sealed class SmokeAddress
{
    public string City { get; set; } = string.Empty;
}

public sealed class SmokeOrder
{
    public int Id { get; set; }
    public string CustomerName { get; set; } = string.Empty;
    public SmokeStatus Status { get; set; }
    public SmokeAddress Address { get; set; } = new();
    public string IgnoredSource { get; set; } = string.Empty;
}

public sealed class SmokeAddressDto
{
    public string City { get; set; } = string.Empty;
}

public sealed class SmokeOrderDto
{
    public long Id { get; set; }
    public string Name { get; set; } = string.Empty;
    public string Status { get; set; } = string.Empty;
    public SmokeAddressDto Address { get; set; } = new();
    public string Internal { get; set; } = "default";
}

[GenerateMappings]
public static partial class SmokeMappings
{
    [MapMember(nameof(SmokeOrder.CustomerName), nameof(SmokeOrderDto.Name))]
    [IgnoreMember(nameof(SmokeOrderDto.Internal))]
    public static partial SmokeOrderDto ToDto(SmokeOrder source);

    [MapMember(nameof(SmokeOrder.CustomerName), nameof(SmokeOrderDto.Name))]
    [IgnoreMember(nameof(SmokeOrderDto.Internal))]
    public static partial void ToDto(SmokeOrder source, SmokeOrderDto destination);

    public static partial SmokeAddressDto ToDto(SmokeAddress source);
}
'@

    # Ensure SmokeTracker is registered in DI cleanly.
    $programCs = $programCs.Replace(
        "services.AddAsterMediator(options =>",
        "services.AddSingleton<SmokeTracker>();`nservices.AddAsterMediator(options =>")

    foreach ($scenario in $scenarios) {
        $scenarioDir = Join-Path $smokeRoot $scenario.Name
        if (Test-Path $scenarioDir) {
            Remove-Item -Path $scenarioDir -Recurse -Force
        }
        New-Item -ItemType Directory -Force -Path $scenarioDir | Out-Null

        $globalJson = @"
{
  "sdk": {
    "version": "$($scenario.SdkVersion)",
    "rollForward": "latestFeature",
    "allowPrerelease": false
  }
}
"@
        Set-Content -Path (Join-Path $scenarioDir 'global.json') -Value $globalJson -Encoding utf8NoBOM

        $extraSourceXml = ''
        $extraMappingXml = ''
        if ($localGlobalPackages) {
            $escapedCache = [System.Security.SecurityElement]::Escape($localGlobalPackages)
            $extraSourceXml = "`n    <add key=`"local-global-cache`" value=`"$escapedCache`" />"
            $extraMappingXml = @"

    <packageSource key="local-global-cache">
      <package pattern="*" />
    </packageSource>
"@
        }

        $escapedFeed = [System.Security.SecurityElement]::Escape($feedDir)
        $nugetConfig = @"
<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <clear />
    <add key="local-feed" value="$escapedFeed" />$extraSourceXml
    <add key="nuget.org" value="https://api.nuget.org/v3/index.json" />
  </packageSources>
  <packageSourceMapping>
    <packageSource key="local-feed">
      <package pattern="Aster.*" />
    </packageSource>$extraMappingXml
    <packageSource key="nuget.org">
      <package pattern="*" />
    </packageSource>
  </packageSourceMapping>
</configuration>
"@
        Set-Content -Path (Join-Path $scenarioDir 'NuGet.config') -Value $nugetConfig -Encoding utf8NoBOM

        $csproj = @"
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <OutputType>Exe</OutputType>
    <TargetFramework>$($scenario.TargetFramework)</TargetFramework>
    <Nullable>enable</Nullable>
    <ImplicitUsings>enable</ImplicitUsings>
    <TreatWarningsAsErrors>true</TreatWarningsAsErrors>
  </PropertyGroup>
  <ItemGroup>
    <PackageReference Include="Microsoft.Extensions.DependencyInjection" Version="$($scenario.DiPackageVersion)" />
    <PackageReference Include="Aster.Mediator" Version="$resolvedVersion" />
    <PackageReference Include="Aster.Mediator.SourceGenerator" Version="$resolvedVersion" PrivateAssets="all" />
    <PackageReference Include="Aster.Mapping" Version="$resolvedVersion" />
    <PackageReference Include="Aster.Mapping.SourceGenerator" Version="$resolvedVersion" PrivateAssets="all" />
    <PackageReference Include="Aster.Messaging.Persistence" Version="$resolvedVersion" />
  </ItemGroup>
</Project>
"@
        Set-Content -Path (Join-Path $scenarioDir 'ConsumerSmoke.csproj') -Value $csproj -Encoding utf8NoBOM
        Set-Content -Path (Join-Path $scenarioDir 'Program.cs') -Value $programCs -Encoding utf8NoBOM

        Push-Location $scenarioDir
        try {
            $activeSdk = (& dotnet --version).Trim()
            if (-not $activeSdk.StartsWith($scenario.SdkMajorPrefix, [StringComparison]::Ordinal)) {
                throw "Expected SDK $($scenario.SdkMajorPrefix)* via global.json, got '$activeSdk'."
            }
            Write-Host "Running package smoke [$($scenario.Name)]: SDK=$activeSdk, TFM=$($scenario.TargetFramework), Aster=$resolvedVersion"

            $restoreOut = & dotnet restore --configfile (Join-Path $scenarioDir 'NuGet.config') --packages $packagesDir 2>&1
            if ($LASTEXITCODE -ne 0) {
                $restoreOut | ForEach-Object { Write-Host (Format-SafePath -Text ([string]$_)) }
                throw "dotnet restore failed for $($scenario.Name) (exit $LASTEXITCODE)."
            }

            $buildOut = & dotnet build -c $Configuration --no-restore 2>&1
            if ($LASTEXITCODE -ne 0) {
                $buildOut | ForEach-Object { Write-Host (Format-SafePath -Text ([string]$_)) }
                throw "dotnet build failed for $($scenario.Name) (exit $LASTEXITCODE)."
            }

            $runOut = & dotnet run -c $Configuration --no-build 2>&1
            if ($runOut) {
                $runOut | ForEach-Object { Write-Host (Format-SafePath -Text ([string]$_)) }
            }
            if ($LASTEXITCODE -ne 0) {
                throw "dotnet run failed for $($scenario.Name) (exit $LASTEXITCODE)."
            }
        }
        finally {
            Pop-Location
        }
    }

    Write-Host "Package smoke verification PASSED for target(s): $Target."
}
finally {
    Pop-Location
}
