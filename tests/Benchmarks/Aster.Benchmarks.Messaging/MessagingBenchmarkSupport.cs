using System.Diagnostics;
using System.Text.Json;
using Aster.Messaging;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Wolverine;
using Wolverine.Configuration;
using Wolverine.Persistence.Durability;
using Wolverine.Tracking;

namespace Aster.Benchmarks.Messaging;

internal static class MessagingParityAssertions
{
    public static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidOperationException($"Benchmark parity/fairness check failed: {message}");
        }
    }

    public static void AssertEqualJson<T>(T expected, T actual, string scenario, string implementation)
    {
        var expectedJson = JsonSerializer.Serialize(expected);
        var actualJson = JsonSerializer.Serialize(actual);
        if (!string.Equals(expectedJson, actualJson, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"Benchmark parity/fairness check failed: '{scenario}' ({implementation}) mismatch. Expected: {expectedJson} Actual: {actualJson}");
        }
    }

    public static void AssertNullLogging(IServiceProvider services, string label)
    {
        var loggerFactory = services.GetRequiredService<ILoggerFactory>();
        var probeLogger = loggerFactory.CreateLogger("Aster.Benchmarks.Messaging.Probe");
        Require(
            !probeLogger.IsEnabled(LogLevel.Warning) && !probeLogger.IsEnabled(LogLevel.Information),
            $"{label}: expected NullLogger/disabled logging, but log levels were enabled.");
    }

    public static void AssertNoHealthCheckHostedServices(IServiceProvider services, string label)
    {
        var hostedServices = services.GetServices<IHostedService>().ToArray();
        var healthHosted = hostedServices
            .Where(s => s.GetType().FullName?.Contains("HealthCheck", StringComparison.OrdinalIgnoreCase) == true)
            .Select(s => s.GetType().FullName)
            .ToArray();

        Require(
            healthHosted.Length == 0,
            $"{label}: background health check hosted services must be disabled (found: {string.Join(", ", healthHosted)}).");
    }

    public static void AssertWolverineFairness(
        IHost host,
        string localQueueName,
        Type messageType,
        string label)
    {
        Require(
            !host.Services.GetServices<IMessageStore>().Any(),
            $"{label}: Wolverine must not register any IMessageStore.");

        var runtime = host.GetRuntime();
        Require(
            runtime.Storage is NullMessageStore,
            $"{label}: expected NullMessageStore, got {runtime.Storage?.GetType().FullName ?? "null"}.");
        Require(
            !runtime.Options.Durability.DurabilityAgentEnabled,
            $"{label}: Wolverine DurabilityAgentEnabled must be false.");
        Require(
            !runtime.Options.Heartbeat.Enabled,
            $"{label}: Wolverine Heartbeat must be disabled.");

        var endpoint = runtime.Endpoints.EndpointByName(localQueueName)
            ?? runtime.Endpoints.LocalQueueForMessageType(messageType);
        Require(endpoint is not null, $"{label}: local queue endpoint '{localQueueName}' was not configured.");
        Require(
            endpoint!.Mode == EndpointMode.BufferedInMemory,
            $"{label}: local queue '{localQueueName}' mode must be BufferedInMemory, got {endpoint.Mode}.");
        Require(
            endpoint.MaxDegreeOfParallelism == 1,
            $"{label}: local queue '{localQueueName}' MaxDegreeOfParallelism must be 1, got {endpoint.MaxDegreeOfParallelism}.");
        Require(
            !endpoint.TelemetryEnabled,
            $"{label}: local queue '{localQueueName}' TelemetryEnabled must be false.");
    }

    public static void AssertAsterInMemoryEndpoint(
        IServiceProvider services,
        string endpointName,
        string label)
    {
        var topology = services.GetRequiredService<IMessagingTopology>();
        var endpoint = topology.Endpoints.FirstOrDefault(e => string.Equals(e.Name, endpointName, StringComparison.Ordinal));
        Require(endpoint is not null, $"{label}: missing endpoint '{endpointName}' in IMessagingTopology.");
        Require(
            endpoint!.ConcurrentMessageLimit == 1,
            $"{label}: endpoint '{endpointName}' ConcurrentMessageLimit must be 1, got {endpoint.ConcurrentMessageLimit}.");

        var busState = services.GetRequiredService<IMessageBusState>();
        Require(busState.IsStarted, $"{label}: ASTER messaging bus must be started.");
        var caps = busState.GetTransportCapabilities(endpoint.TransportName);
        Require(
            string.Equals(caps.MessagingSystem, "aster_inmemory", StringComparison.Ordinal),
            $"{label}: expected library InMemoryTransport ('aster_inmemory'), got '{caps.MessagingSystem}'.");
    }

    public static void ConfigureEmptyHostLogging(IServiceCollection services)
    {
        services.Replace(ServiceDescriptor.Singleton<ILoggerFactory>(NullLoggerFactory.Instance));
        services.Replace(ServiceDescriptor.Singleton(typeof(ILogger<>), typeof(NullLogger<>)));
    }

    public static void RemoveHealthCheckRegistrations(IServiceCollection services)
    {
        for (var i = services.Count - 1; i >= 0; i--)
        {
            var d = services[i];
            var serviceName = d.ServiceType.FullName ?? string.Empty;
            var implName = d.ImplementationType?.FullName
                ?? d.ImplementationInstance?.GetType().FullName
                ?? string.Empty;

            if (serviceName.Contains("HealthCheck", StringComparison.OrdinalIgnoreCase)
                || implName.Contains("HealthCheck", StringComparison.OrdinalIgnoreCase))
            {
                services.RemoveAt(i);
            }
        }
    }

    public static void StopAndDisposeHost(IHost host)
    {
        try
        {
            host.StopAsync().GetAwaiter().GetResult();
        }
        finally
        {
            if (host is IAsyncDisposable asyncDisposable)
            {
                asyncDisposable.DisposeAsync().AsTask().GetAwaiter().GetResult();
            }
            else
            {
                host.Dispose();
            }
        }
    }

    public static void DisposeScope(IServiceScope scope)
    {
        if (scope is IAsyncDisposable asyncDisposable)
        {
            asyncDisposable.DisposeAsync().AsTask().GetAwaiter().GetResult();
        }
        else
        {
            scope.Dispose();
        }
    }

    public static double MeasureAndLogHostIdleAlloc(string label, int durationMs = 1000)
    {
        var before = GC.GetTotalAllocatedBytes(precise: true);
        var sw = Stopwatch.StartNew();
        Thread.Sleep(durationMs);
        sw.Stop();
        var after = GC.GetTotalAllocatedBytes(precise: true);
        var deltaBytes = Math.Max(0L, after - before);
        var elapsedMs = Math.Max(1.0, sw.Elapsed.TotalMilliseconds);
        var idleAllocBytesPerMs = deltaBytes / elapsedMs;
        Console.WriteLine(
            FormattableString.Invariant(
                $"[{label}] idleAllocBytes={deltaBytes} idleElapsedMs={elapsedMs:F1} idleAllocBytesPerMs={idleAllocBytesPerMs:F3}"));
        return idleAllocBytesPerMs;
    }
}

/// <summary>
/// Per-operation <see cref="TaskCompletionSource{TResult}"/> latch for async messaging benchmarks (ADR-030 R30-5).
/// Each operation creates a dedicated <see cref="TaskCompletionSource{TResult}"/> with
/// <see cref="TaskCreationOptions.RunContinuationsAsynchronously"/>, handlers pass the operation sequence number
/// and ignore stale completions, and <c>[IterationCleanup]</c> asserts <c>handlersCompleted == opsStarted</c>.
/// </summary>
public sealed class OpCompletionLatch
{
    private sealed record PendingOp(long Seq, TaskCompletionSource<bool> Tcs);

    private long _nextSeq;
    private PendingOp? _pending;
    private long _opsStarted;
    private long _handlersCompleted;
    private long _staleCompletionsIgnored;
    private long _invalidPayloads;

    public Task BeginOp(out long seq)
    {
        seq = Interlocked.Increment(ref _nextSeq);
        Interlocked.Increment(ref _opsStarted);
        var pending = new PendingOp(seq, new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously));
        Volatile.Write(ref _pending, pending);
        return pending.Tcs.Task;
    }

    public void CompleteOp(long seq)
    {
        var current = Volatile.Read(ref _pending);
        if (current is null || current.Seq != seq)
        {
            Interlocked.Increment(ref _staleCompletionsIgnored);
            return;
        }

        Interlocked.Increment(ref _handlersCompleted);
        current.Tcs.TrySetResult(true);
    }

    public void RecordInvalidPayload() => Interlocked.Increment(ref _invalidPayloads);

    public long StaleCompletionsIgnored => Volatile.Read(ref _staleCompletionsIgnored);

    public void AssertAndResetIteration(string label)
    {
        var ops = Interlocked.Exchange(ref _opsStarted, 0);
        var handled = Interlocked.Exchange(ref _handlersCompleted, 0);
        var stale = Interlocked.Exchange(ref _staleCompletionsIgnored, 0);
        var invalid = Interlocked.Exchange(ref _invalidPayloads, 0);
        Volatile.Write(ref _pending, null);

        MessagingParityAssertions.Require(
            invalid == 0,
            $"{label}: observed {invalid} invalid round-trip payload(s).");
        MessagingParityAssertions.Require(
            stale == 0,
            $"{label}: observed {stale} stale or out-of-order completion(s).");
        MessagingParityAssertions.Require(
            handled == ops,
            $"{label}: handler count ({handled}) != operation count ({ops}).");
    }

    public void ResetAfterVerification()
    {
        Interlocked.Exchange(ref _opsStarted, 0);
        Interlocked.Exchange(ref _handlersCompleted, 0);
        Interlocked.Exchange(ref _staleCompletionsIgnored, 0);
        Interlocked.Exchange(ref _invalidPayloads, 0);
        Volatile.Write(ref _pending, null);
    }
}

/// <summary>
/// Per-batch completion latch for A2 (<c>PublishBatch</c> 100 vs 100 x <c>Publish</c>) using per-item index tracking
/// and <see cref="TaskCreationOptions.RunContinuationsAsynchronously"/> (ADR-030 R30-5).
/// </summary>
public sealed class BatchCompletionLatch
{
    private sealed class PendingBatch(long batchId, int expectedCount)
    {
        private long _seenLow;
        private long _seenHigh;
        private int _receivedCount;

        public long BatchId { get; } = batchId;
        public int ExpectedCount { get; } = expectedCount;
        public TaskCompletionSource<bool> Tcs { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool TryAcceptItem(int index, out bool completed)
        {
            completed = false;
            if (index < 0 || index >= ExpectedCount || ExpectedCount > 128)
            {
                return false;
            }

            bool duplicate;
            if (index < 64)
            {
                var bit = 1L << index;
                duplicate = (Interlocked.Or(ref _seenLow, bit) & bit) != 0;
            }
            else
            {
                var bit = 1L << (index - 64);
                duplicate = (Interlocked.Or(ref _seenHigh, bit) & bit) != 0;
            }

            if (duplicate)
            {
                return false;
            }

            var received = Interlocked.Increment(ref _receivedCount);
            if (received == ExpectedCount)
            {
                completed = true;
            }

            return true;
        }
    }

    private long _nextBatchId;
    private PendingBatch? _pending;
    private long _opsStarted;
    private long _handlersCompleted;
    private long _staleCompletionsIgnored;
    private long _invalidItems;

    public Task BeginBatch(int count, out long batchId)
    {
        if (count is <= 0 or > 128)
        {
            throw new ArgumentOutOfRangeException(nameof(count), count, "Batch size must be between 1 and 128.");
        }

        batchId = Interlocked.Increment(ref _nextBatchId);
        Interlocked.Add(ref _opsStarted, count);
        var pending = new PendingBatch(batchId, count);
        Volatile.Write(ref _pending, pending);
        return pending.Tcs.Task;
    }

    public void CompleteItem(long batchId, int index, bool payloadValid)
    {
        if (!payloadValid)
        {
            Interlocked.Increment(ref _invalidItems);
        }

        var current = Volatile.Read(ref _pending);
        if (current is null || current.BatchId != batchId)
        {
            Interlocked.Increment(ref _staleCompletionsIgnored);
            return;
        }

        if (!current.TryAcceptItem(index, out var completed))
        {
            Interlocked.Increment(ref _invalidItems);
            return;
        }

        Interlocked.Increment(ref _handlersCompleted);
        if (completed)
        {
            current.Tcs.TrySetResult(true);
        }
    }

    public void AssertAndResetIteration(string label)
    {
        var ops = Interlocked.Exchange(ref _opsStarted, 0);
        var handled = Interlocked.Exchange(ref _handlersCompleted, 0);
        var stale = Interlocked.Exchange(ref _staleCompletionsIgnored, 0);
        var invalid = Interlocked.Exchange(ref _invalidItems, 0);
        Volatile.Write(ref _pending, null);

        MessagingParityAssertions.Require(
            invalid == 0,
            $"{label}: observed {invalid} invalid or duplicate batch item(s).");
        MessagingParityAssertions.Require(
            stale == 0,
            $"{label}: observed {stale} stale batch item completion(s).");
        MessagingParityAssertions.Require(
            handled == ops,
            $"{label}: handled message count ({handled}) != sent message count ({ops}).");
    }

    public void ResetAfterVerification()
    {
        Interlocked.Exchange(ref _opsStarted, 0);
        Interlocked.Exchange(ref _handlersCompleted, 0);
        Interlocked.Exchange(ref _staleCompletionsIgnored, 0);
        Interlocked.Exchange(ref _invalidItems, 0);
        Volatile.Write(ref _pending, null);
    }
}

/// <summary>
/// Step-order and completion tracker for B2 3-step workflows:
/// (1) consume OrderPlaced -> (2) mediator ReserveStock -> (3) consume StockReserved (ADR-030 R30-8).
/// </summary>
public sealed class WorkflowCompletionTracker
{
    private sealed class PendingWorkflowOp(long seq)
    {
        private int _stage;

        public long Seq { get; } = seq;
        public TaskCompletionSource<bool> Tcs { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool TryAdvance(int expectedCurrentStage, int nextStage) =>
            Interlocked.CompareExchange(ref _stage, nextStage, expectedCurrentStage) == expectedCurrentStage;
    }

    private long _nextSeq;
    private PendingWorkflowOp? _pending;
    private long _opsStarted;
    private long _step1Count;
    private long _step2Count;
    private long _step3Count;
    private long _orderViolations;
    private long _staleCompletionsIgnored;
    private long _invalidPayloads;

    public Task BeginOp(out long seq)
    {
        seq = Interlocked.Increment(ref _nextSeq);
        Interlocked.Increment(ref _opsStarted);
        var pending = new PendingWorkflowOp(seq);
        Volatile.Write(ref _pending, pending);
        return pending.Tcs.Task;
    }

    public void RecordStep1(long seq)
    {
        var current = Volatile.Read(ref _pending);
        if (current is null || current.Seq != seq)
        {
            Interlocked.Increment(ref _staleCompletionsIgnored);
            return;
        }

        if (!current.TryAdvance(expectedCurrentStage: 0, nextStage: 1))
        {
            Interlocked.Increment(ref _orderViolations);
            return;
        }

        Interlocked.Increment(ref _step1Count);
    }

    public void RecordStep2(long seq)
    {
        var current = Volatile.Read(ref _pending);
        if (current is null || current.Seq != seq)
        {
            Interlocked.Increment(ref _staleCompletionsIgnored);
            return;
        }

        if (!current.TryAdvance(expectedCurrentStage: 1, nextStage: 2))
        {
            Interlocked.Increment(ref _orderViolations);
            return;
        }

        Interlocked.Increment(ref _step2Count);
    }

    public void RecordStep3AndComplete(long seq)
    {
        var current = Volatile.Read(ref _pending);
        if (current is null || current.Seq != seq)
        {
            Interlocked.Increment(ref _staleCompletionsIgnored);
            return;
        }

        if (!current.TryAdvance(expectedCurrentStage: 2, nextStage: 3))
        {
            Interlocked.Increment(ref _orderViolations);
            return;
        }

        Interlocked.Increment(ref _step3Count);
        current.Tcs.TrySetResult(true);
    }

    public void RecordInvalidPayload() => Interlocked.Increment(ref _invalidPayloads);

    public void AssertAndResetIteration(string label)
    {
        var ops = Interlocked.Exchange(ref _opsStarted, 0);
        var s1 = Interlocked.Exchange(ref _step1Count, 0);
        var s2 = Interlocked.Exchange(ref _step2Count, 0);
        var s3 = Interlocked.Exchange(ref _step3Count, 0);
        var violations = Interlocked.Exchange(ref _orderViolations, 0);
        var stale = Interlocked.Exchange(ref _staleCompletionsIgnored, 0);
        var invalid = Interlocked.Exchange(ref _invalidPayloads, 0);
        Volatile.Write(ref _pending, null);

        MessagingParityAssertions.Require(
            invalid == 0,
            $"{label}: observed {invalid} invalid workflow payload(s).");
        MessagingParityAssertions.Require(
            violations == 0,
            $"{label}: observed {violations} workflow step-ordering violation(s).");
        MessagingParityAssertions.Require(
            stale == 0,
            $"{label}: observed {stale} stale workflow completion(s).");
        MessagingParityAssertions.Require(
            s1 == ops && s2 == ops && s3 == ops,
            $"{label}: workflow step counts (step1={s1}, step2={s2}, step3={s3}) must all equal ops ({ops}).");
    }

    public void ResetAfterVerification()
    {
        Interlocked.Exchange(ref _opsStarted, 0);
        Interlocked.Exchange(ref _step1Count, 0);
        Interlocked.Exchange(ref _step2Count, 0);
        Interlocked.Exchange(ref _step3Count, 0);
        Interlocked.Exchange(ref _orderViolations, 0);
        Interlocked.Exchange(ref _staleCompletionsIgnored, 0);
        Interlocked.Exchange(ref _invalidPayloads, 0);
        Volatile.Write(ref _pending, null);
    }
}
