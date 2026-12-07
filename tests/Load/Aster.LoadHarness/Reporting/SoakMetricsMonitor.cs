using System.Diagnostics;
using System.Globalization;
using System.Net.Http.Headers;
using System.Net.NetworkInformation;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Aster.LoadHarness.Reporting;

public sealed record SoakSample(
    DateTimeOffset TimestampUtc,
    double ElapsedSeconds,
    string Phase,
    long WorkingSetBytes,
    long PrivateMemoryBytes,
    long ManagedHeapBytes,
    int Gen0Count,
    int Gen1Count,
    int Gen2Count,
    int HandleCount,
    int TcpEstablishedCount,
    int? BrokerConnectionCount,
    int? BrokerChannelCount,
    long PublishedCount,
    long UniqueReceivedCount,
    long DuplicateCount,
    long InFlightBacklog,
    double RateMsgPerSec,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] double? IntervalLatencyP50Ms = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] double? IntervalLatencyP99Ms = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] double? IntervalLatencyMaxMs = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] long? IntervalLatencySampleCount = null);

public sealed record SoakLeakVerdict(
    bool Passed,
    string? FailureReason,
    SoakSummary Summary);

public static class SoakLeakEvaluator
{
    public static SoakLeakVerdict Evaluate(
        IReadOnlyList<SoakSample> samples,
        double maxRssGrowthPercentPerHour,
        string? samplesFile = null,
        double durationSeconds = 0,
        double warmupSeconds = 0,
        double targetRateMsgPerSec = 0,
        IReadOnlyList<SoakLatencyWindow>? latencyWindows = null)
    {
        ArgumentNullException.ThrowIfNull(samples);
        if (samples.Count == 0)
        {
            return new SoakLeakVerdict(
                Passed: false,
                FailureReason: "No soak resource samples were collected.",
                Summary: new SoakSummary
                {
                    DurationSeconds = durationSeconds,
                    WarmupSeconds = warmupSeconds,
                    TargetRateMsgPerSec = targetRateMsgPerSec,
                    SamplesFile = samplesFile,
                    LatencyWindows = latencyWindows is { Count: > 0 } ? latencyWindows : null,
                });
        }

        var measured = samples.Where(static s => string.Equals(s.Phase, "measured", StringComparison.OrdinalIgnoreCase)).ToArray();
        if (measured.Length == 0)
        {
            measured = [.. samples];
        }

        var baselineRss = measured.Length >= 4
            ? (long)Math.Round(LoadReportSummary.ComputeMedian([measured[0].WorkingSetBytes, measured[1].WorkingSetBytes]))
            : measured[0].WorkingSetBytes;
        var finalRss = measured[^1].WorkingSetBytes;
        var peakRss = measured.Max(static s => s.WorkingSetBytes);

        var netGrowthPct = baselineRss > 0
            ? ((finalRss - baselineRss) / (double)baselineRss) * 100.0
            : 0.0;

        var slopeBytesPerHour = ComputeRssSlopeBytesPerHour(measured);
        var growthPctPerHour = baselineRss > 0
            ? (slopeBytesPerHour / baselineRss) * 100.0
            : 0.0;

        var gen2Delta = Math.Max(0, measured[^1].Gen2Count - measured[0].Gen2Count);

        var baselineHandles = measured[0].HandleCount;
        var finalHandles = measured[^1].HandleCount;
        var peakHandles = measured.Max(static s => s.HandleCount);

        var baselineTcp = measured[0].TcpEstablishedCount;
        var finalTcp = measured[^1].TcpEstablishedCount;
        var peakTcp = measured.Max(static s => s.TcpEstablishedCount);

        var connSamples = measured.Where(static s => s.BrokerConnectionCount.HasValue).ToArray();
        int? baseConn = connSamples.Length > 0 ? connSamples[0].BrokerConnectionCount : null;
        int? finalConn = connSamples.Length > 0 ? connSamples[^1].BrokerConnectionCount : null;
        int? peakConn = connSamples.Length > 0 ? connSamples.Max(static s => s.BrokerConnectionCount) : null;

        var chanSamples = measured.Where(static s => s.BrokerChannelCount.HasValue).ToArray();
        int? baseChan = chanSamples.Length > 0 ? chanSamples[0].BrokerChannelCount : null;
        int? finalChan = chanSamples.Length > 0 ? chanSamples[^1].BrokerChannelCount : null;
        int? peakChan = chanSamples.Length > 0 ? chanSamples.Max(static s => s.BrokerChannelCount) : null;

        var span = measured[^1].TimestampUtc - measured[0].TimestampUtc;
        var effectiveDuration = durationSeconds > 0 ? durationSeconds : span.TotalSeconds;
        var failures = new List<string>();

        if (span >= TimeSpan.FromMinutes(15))
        {
            if (growthPctPerHour > maxRssGrowthPercentPerHour && netGrowthPct > 0.0)
            {
                failures.Add(string.Create(
                    CultureInfo.InvariantCulture,
                    $"RSS leak detected: slope {growthPctPerHour:F2}%/h (net {netGrowthPct:F2}%) exceeds threshold {maxRssGrowthPercentPerHour:F2}%/h."));
            }
        }
        else
        {
            var shortRunMaxNetPct = Math.Min(
                maxRssGrowthPercentPerHour,
                Math.Max(3.0, (maxRssGrowthPercentPerHour * Math.Max(span.TotalHours, 0.0)) + 2.0));
            if (netGrowthPct > shortRunMaxNetPct)
            {
                failures.Add(string.Create(
                    CultureInfo.InvariantCulture,
                    $"RSS growth {netGrowthPct:F2}% over {span.TotalMinutes:F1}m exceeds proportional threshold {shortRunMaxNetPct:F2}%."));
            }
        }

        if (baseChan is { } bc && finalChan is { } fc)
        {
            var chanLimit = bc + 4;
            if (fc > chanLimit)
            {
                failures.Add($"Broker channel leak detected: baseline={bc}, final={fc}, limit={chanLimit}.");
            }
        }

        if (baseConn is { } bcn && finalConn is { } fcn)
        {
            var connLimit = bcn + 4;
            if (fcn > connLimit)
            {
                failures.Add($"Broker connection leak detected: baseline={bcn}, final={fcn}, limit={connLimit}.");
            }
        }

        if (baselineHandles > 0 && finalHandles > 0)
        {
            var durationScale = Math.Clamp(span.TotalHours, 1.0 / 12.0, 1.0);
            var hourlyHandleAllowance = Math.Max(250.0, baselineHandles * 0.5);
            var allowedHandleGrowth = (int)Math.Ceiling(Math.Max(100.0, hourlyHandleAllowance * durationScale));
            var handleLimit = baselineHandles + allowedHandleGrowth;
            if (finalHandles > handleLimit)
            {
                failures.Add($"OS handle leak detected: baseline={baselineHandles}, final={finalHandles}, limit={handleLimit}.");
            }
        }

        var summary = new SoakSummary
        {
            DurationSeconds = effectiveDuration,
            WarmupSeconds = warmupSeconds,
            TargetRateMsgPerSec = targetRateMsgPerSec,
            SampleCount = measured.Length,
            BaselineRssBytes = baselineRss,
            PeakRssBytes = peakRss,
            FinalRssBytes = finalRss,
            RssNetGrowthPercent = netGrowthPct,
            RssGrowthPercentPerHour = growthPctPerHour,
            Gen2Delta = gen2Delta,
            BaselineHandles = baselineHandles,
            FinalHandles = finalHandles,
            PeakHandles = peakHandles,
            BaselineTcpConnections = baselineTcp,
            FinalTcpConnections = finalTcp,
            PeakTcpConnections = peakTcp,
            BaselineBrokerConnections = baseConn,
            FinalBrokerConnections = finalConn,
            PeakBrokerConnections = peakConn,
            BaselineBrokerChannels = baseChan,
            FinalBrokerChannels = finalChan,
            PeakBrokerChannels = peakChan,
            SamplesFile = samplesFile,
            LatencyWindows = latencyWindows is { Count: > 0 } ? latencyWindows : null,
        };

        return new SoakLeakVerdict(
            Passed: failures.Count == 0,
            FailureReason: failures.Count == 0 ? null : string.Join("; ", failures),
            Summary: summary);
    }

    private static double ComputeRssSlopeBytesPerHour(SoakSample[] samples)
    {
        if (samples.Length < 2)
        {
            return 0.0;
        }

        var t0 = samples[0].TimestampUtc;
        var spanHours = (samples[^1].TimestampUtc - t0).TotalHours;
        if (spanHours <= 1e-6)
        {
            return 0.0;
        }

        double sumX = 0;
        double sumY = 0;
        double sumXX = 0;
        double sumXY = 0;
        var n = samples.Length;

        for (var i = 0; i < n; i++)
        {
            var x = (samples[i].TimestampUtc - t0).TotalHours;
            var y = (double)samples[i].WorkingSetBytes;
            sumX += x;
            sumY += y;
            sumXX += x * x;
            sumXY += x * y;
        }

        var denom = (n * sumXX) - (sumX * sumX);
        if (Math.Abs(denom) <= 1e-12)
        {
            return (samples[^1].WorkingSetBytes - samples[0].WorkingSetBytes) / spanHours;
        }

        return ((n * sumXY) - (sumX * sumY)) / denom;
    }
}

public sealed class SoakMetricsMonitor : IAsyncDisposable
{
    private static readonly UTF8Encoding Utf8NoBom = new(encoderShouldEmitUTF8Identifier: false);
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        WriteIndented = false,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    };

    private readonly TimeSpan _interval;
    private readonly string? _samplesPath;
    private readonly HashSet<int> _watchedPorts;
    private readonly HttpClient? _rabbitManagementClient;
    private readonly Func<(long Published, long Received, long Duplicates)> _countersProvider;
    private readonly Func<string> _phaseProvider;
    private readonly Func<(double P50Ms, double P99Ms, double MaxMs, long SampleCount)?>? _intervalLatencyProvider;
    private readonly List<SoakSample> _samples = [];
    private readonly object _samplesLock = new();
    private readonly SemaphoreSlim _captureLock = new(1, 1);

    private CancellationTokenSource? _cts;
    private Task? _loopTask;
    private long _startTimestamp;
    private long _lastSampleTimestamp;
    private long _lastUniqueReceived;

    public SoakMetricsMonitor(
        TimeSpan interval,
        string? samplesPath,
        IEnumerable<int> watchedPorts,
        string? rabbitManagementHost,
        int? rabbitManagementPort,
        Func<(long Published, long Received, long Duplicates)> countersProvider,
        Func<string> phaseProvider,
        Func<(double P50Ms, double P99Ms, double MaxMs, long SampleCount)?>? intervalLatencyProvider = null)
    {
        _interval = interval;
        _samplesPath = samplesPath;
        _watchedPorts = [.. watchedPorts.Where(static p => p > 0)];
        _countersProvider = countersProvider;
        _phaseProvider = phaseProvider;
        _intervalLatencyProvider = intervalLatencyProvider;

        if (!string.IsNullOrWhiteSpace(rabbitManagementHost) && rabbitManagementPort is > 0)
        {
            _rabbitManagementClient = new HttpClient
            {
                BaseAddress = new Uri($"http://{rabbitManagementHost}:{rabbitManagementPort.Value}/api/"),
                Timeout = TimeSpan.FromSeconds(5),
            };
            var creds = Convert.ToBase64String(
                Encoding.ASCII.GetBytes($"{LoadContainerHelpers.RabbitMqUsername}:{LoadContainerHelpers.RabbitMqPassword}"));
            _rabbitManagementClient.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic", creds);
        }

        if (!string.IsNullOrWhiteSpace(_samplesPath))
        {
            var dir = Path.GetDirectoryName(_samplesPath);
            if (!string.IsNullOrWhiteSpace(dir))
            {
                Directory.CreateDirectory(dir);
            }

            File.WriteAllText(_samplesPath, string.Empty, Utf8NoBom);
        }
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _startTimestamp = Stopwatch.GetTimestamp();
        _lastSampleTimestamp = _startTimestamp;
        _lastUniqueReceived = 0;

        await CaptureSampleAsync(cancellationToken).ConfigureAwait(false);

        _cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _loopTask = Task.Run(() => RunLoopAsync(_cts.Token), CancellationToken.None);
    }

    public async Task CaptureSampleNowAsync(CancellationToken cancellationToken) =>
        await CaptureSampleAsync(cancellationToken).ConfigureAwait(false);

    public async Task StopAsync()
    {
        if (_cts is not null)
        {
            await _cts.CancelAsync().ConfigureAwait(false);
        }

        if (_loopTask is not null)
        {
            try
            {
                await _loopTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }

        await CaptureSampleAsync(CancellationToken.None).ConfigureAwait(false);
    }

    public IReadOnlyList<SoakSample> GetSamplesSnapshot()
    {
        lock (_samplesLock)
        {
            return [.. _samples];
        }
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await StopAsync().ConfigureAwait(false);
        }
        catch
        {
        }

        _cts?.Dispose();
        _rabbitManagementClient?.Dispose();
        _captureLock.Dispose();
    }

    private async Task RunLoopAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(_interval);
        while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
        {
            await CaptureSampleAsync(ct).ConfigureAwait(false);
        }
    }

    private async Task CaptureSampleAsync(CancellationToken ct)
    {
        await _captureLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            long workingSet = 0;
            long privateBytes = 0;
            var handleCount = 0;
            try
            {
                using var proc = Process.GetCurrentProcess();
                proc.Refresh();
                workingSet = proc.WorkingSet64;
                privateBytes = proc.PrivateMemorySize64;
                handleCount = proc.HandleCount;
            }
            catch
            {
            }

            var managedHeap = GC.GetTotalMemory(forceFullCollection: false);
            var gen0 = GC.CollectionCount(0);
            var gen1 = GC.CollectionCount(1);
            var gen2 = GC.CollectionCount(2);

            var tcpCount = CountEstablishedTcpConnections(_watchedPorts);
            var (brokerConns, brokerChans) = await QueryRabbitMqCountsAsync(ct).ConfigureAwait(false);

            var nowTs = Stopwatch.GetTimestamp();
            var totalElapsed = Stopwatch.GetElapsedTime(_startTimestamp, nowTs).TotalSeconds;
            var intervalSec = Math.Max(Stopwatch.GetElapsedTime(_lastSampleTimestamp, nowTs).TotalSeconds, 1e-6);

            var (published, received, duplicates) = _countersProvider();
            var deltaReceived = Math.Max(0L, received - _lastUniqueReceived);
            var rate = totalElapsed < 0.01 ? 0.0 : deltaReceived / intervalSec;
            var intervalLatency = _intervalLatencyProvider?.Invoke();

            _lastSampleTimestamp = nowTs;
            _lastUniqueReceived = received;

            var sample = new SoakSample(
                TimestampUtc: DateTimeOffset.UtcNow,
                ElapsedSeconds: totalElapsed,
                Phase: _phaseProvider(),
                WorkingSetBytes: workingSet,
                PrivateMemoryBytes: privateBytes,
                ManagedHeapBytes: managedHeap,
                Gen0Count: gen0,
                Gen1Count: gen1,
                Gen2Count: gen2,
                HandleCount: handleCount,
                TcpEstablishedCount: tcpCount,
                BrokerConnectionCount: brokerConns,
                BrokerChannelCount: brokerChans,
                PublishedCount: published,
                UniqueReceivedCount: received,
                DuplicateCount: duplicates,
                InFlightBacklog: Math.Max(0L, published - received),
                RateMsgPerSec: rate,
                IntervalLatencyP50Ms: intervalLatency?.P50Ms,
                IntervalLatencyP99Ms: intervalLatency?.P99Ms,
                IntervalLatencyMaxMs: intervalLatency?.MaxMs,
                IntervalLatencySampleCount: intervalLatency?.SampleCount);

            lock (_samplesLock)
            {
                _samples.Add(sample);
            }

            var latencyLogText = intervalLatency is { } il
                ? string.Create(CultureInfo.InvariantCulture, $" p50={il.P50Ms:F1}ms p99={il.P99Ms:F1}ms")
                : string.Empty;

            Console.WriteLine(string.Create(
                CultureInfo.InvariantCulture,
                $"[soak {sample.Phase} {sample.ElapsedSeconds:F0}s] pub={sample.PublishedCount} recv={sample.UniqueReceivedCount} dup={sample.DuplicateCount} backlog={sample.InFlightBacklog} rate={sample.RateMsgPerSec:F0}/s{latencyLogText} rss={sample.WorkingSetBytes / (1024.0 * 1024.0):F1}MiB gen2={sample.Gen2Count} handles={sample.HandleCount} tcp={sample.TcpEstablishedCount} rmqConn={sample.BrokerConnectionCount?.ToString(CultureInfo.InvariantCulture) ?? "-"} rmqCh={sample.BrokerChannelCount?.ToString(CultureInfo.InvariantCulture) ?? "-"}"));

            if (!string.IsNullOrWhiteSpace(_samplesPath))
            {
                var line = JsonSerializer.Serialize(sample, JsonOptions) + "\n";
                await File.AppendAllTextAsync(_samplesPath, line, Utf8NoBom, CancellationToken.None).ConfigureAwait(false);
            }
        }
        finally
        {
            _captureLock.Release();
        }
    }

    private static int CountEstablishedTcpConnections(HashSet<int> ports)
    {
        if (ports.Count == 0)
        {
            return 0;
        }

        try
        {
            var conns = IPGlobalProperties.GetIPGlobalProperties().GetActiveTcpConnections();
            var count = 0;
            foreach (var c in conns)
            {
                if (c.State == TcpState.Established && ports.Contains(c.RemoteEndPoint.Port))
                {
                    count++;
                }
            }

            return count;
        }
        catch
        {
            return -1;
        }
    }

    private async Task<(int? Connections, int? Channels)> QueryRabbitMqCountsAsync(CancellationToken ct)
    {
        if (_rabbitManagementClient is null)
        {
            return (null, null);
        }

        try
        {
            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeoutCts.CancelAfter(TimeSpan.FromSeconds(4));
            using var resp = await _rabbitManagementClient.GetAsync("overview", timeoutCts.Token).ConfigureAwait(false);
            if (!resp.IsSuccessStatusCode)
            {
                return (null, null);
            }

            await using var stream = await resp.Content.ReadAsStreamAsync(timeoutCts.Token).ConfigureAwait(false);
            using var doc = await JsonDocument.ParseAsync(stream, cancellationToken: timeoutCts.Token).ConfigureAwait(false);
            if (doc.RootElement.TryGetProperty("object_totals", out var totals))
            {
                int? conns = totals.TryGetProperty("connections", out var c) && c.TryGetInt32(out var cv) ? cv : null;
                int? chans = totals.TryGetProperty("channels", out var ch) && ch.TryGetInt32(out var chv) ? chv : null;
                return (conns, chans);
            }
        }
        catch
        {
        }

        return (null, null);
    }
}
