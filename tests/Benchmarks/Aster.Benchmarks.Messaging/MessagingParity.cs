using System.Reflection;
using Aster.Mediator;
using BenchmarkDotNet.Attributes;

namespace Aster.Benchmarks.Messaging;

/// <summary>
/// Parity and fairness verifier for <c>Aster.Benchmarks.Messaging</c> (ADR-030 R30-4..R30-12).
/// Runs all <c>[GlobalSetup]</c> fairness checks, single-pass execution, and <c>[IterationCleanup]</c>
/// latches without launching BenchmarkDotNet measurements.
/// </summary>
internal static class MessagingParity
{
    private static readonly Type[] AllBenchmarkClasses =
    [
        typeof(A1AsterInMemoryBenchmarks),
        typeof(A2AsterBatchBenchmarks),
        typeof(A3AsterEnvelopeBuildBenchmarks),
        typeof(A4AsterSerializerBenchmarks),
        typeof(B1AsterInProcessBenchmarks),
        typeof(B1MassTransitInProcessBenchmarks),
        typeof(B1WolverineInProcessBenchmarks),
        typeof(B2AsterMediatorWorkflowBenchmarks),
        typeof(B2MassTransitMediatorWorkflowBenchmarks),
        typeof(B2WolverineMediatorWorkflowBenchmarks),
    ];

    public static void VerifyAll()
    {
        MessagingParityAssertions.Require(
            typeof(MessagingParity).Assembly.GetCustomAttribute<AsterGeneratedMediatorModuleAttribute>() is not null,
            "Aster.Mediator.SourceGenerator did not emit AsterGeneratedMediatorModuleAttribute on Aster.Benchmarks.Messaging.");

        foreach (var benchType in AllBenchmarkClasses)
        {
            AssertStandardBenchmarkAttributes(benchType);
        }

        AssertA2OperationsPerInvoke();

        VerifyAsync().GetAwaiter().GetResult();
    }

    private static async Task VerifyAsync()
    {
        await VerifyA1Async().ConfigureAwait(false);
        await VerifyA2Async().ConfigureAwait(false);
        await VerifyA3Async().ConfigureAwait(false);
        VerifyA4();
        await VerifyB1AsterAsync().ConfigureAwait(false);
        await VerifyB1MassTransitAsync().ConfigureAwait(false);
        await VerifyB1WolverineAsync().ConfigureAwait(false);
        await VerifyB2AsterAsync().ConfigureAwait(false);
        await VerifyB2MassTransitAsync().ConfigureAwait(false);
        await VerifyB2WolverineAsync().ConfigureAwait(false);
    }

    private static void AssertStandardBenchmarkAttributes(Type benchmarkType)
    {
        MessagingParityAssertions.Require(
            benchmarkType.GetCustomAttribute<MemoryDiagnoserAttribute>() is not null,
            $"{benchmarkType.Name}: missing [MemoryDiagnoser].");

        var gcServer = benchmarkType.GetCustomAttribute<GcServerAttribute>();
        var gcServerJob = gcServer?.Config.GetJobs().FirstOrDefault();
        MessagingParityAssertions.Require(
            gcServerJob is not null && !gcServerJob.Environment.Gc.Server,
            $"{benchmarkType.Name}: must specify [GcServer(false)] (ADR-030 R30-6).");

        var gcConcurrent = benchmarkType.GetCustomAttribute<GcConcurrentAttribute>();
        var gcConcurrentJob = gcConcurrent?.Config.GetJobs().FirstOrDefault();
        MessagingParityAssertions.Require(
            gcConcurrentJob is not null && !gcConcurrentJob.Environment.Gc.Concurrent,
            $"{benchmarkType.Name}: must specify [GcConcurrent(false)] (ADR-030 R30-6).");

        var invocationCount = benchmarkType.GetCustomAttribute<InvocationCountAttribute>();
        var invocationJob = invocationCount?.Config.GetJobs().FirstOrDefault();
        MessagingParityAssertions.Require(
            invocationJob is not null && invocationJob.Run.InvocationCount > 0 && invocationJob.Run.UnrollFactor == 1,
            $"{benchmarkType.Name}: must specify explicit [InvocationCount(N, unrollFactor: 1)] (ADR-030 R30-6).");

        var benchmarkMethods = benchmarkType
            .GetMethods(BindingFlags.Public | BindingFlags.Instance)
            .Where(m => m.GetCustomAttribute<BenchmarkAttribute>() is not null)
            .ToArray();

        MessagingParityAssertions.Require(
            benchmarkMethods.Any(m => string.Equals(m.Name, "NoiseFloor", StringComparison.Ordinal)),
            $"{benchmarkType.Name}: missing NoiseFloor [Benchmark] method (ADR-030 R30-6).");

        var requiresIterationCleanup = benchmarkType != typeof(A3AsterEnvelopeBuildBenchmarks)
            && benchmarkType != typeof(A4AsterSerializerBenchmarks);

        if (requiresIterationCleanup)
        {
            var hasCleanup = benchmarkType
                .GetMethods(BindingFlags.Public | BindingFlags.Instance)
                .Any(m => m.GetCustomAttribute<IterationCleanupAttribute>() is not null);
            MessagingParityAssertions.Require(
                hasCleanup,
                $"{benchmarkType.Name}: missing [IterationCleanup] latch assertion (ADR-030 R30-5).");
        }
    }

    private static void AssertA2OperationsPerInvoke()
    {
        var methods = typeof(A2AsterBatchBenchmarks)
            .GetMethods(BindingFlags.Public | BindingFlags.Instance)
            .Where(m => m.GetCustomAttribute<BenchmarkAttribute>() is not null)
            .ToArray();

        MessagingParityAssertions.Require(
            methods.Length == 3,
            $"A2AsterBatchBenchmarks: expected 3 benchmark methods, found {methods.Length}.");

        foreach (var method in methods)
        {
            var attr = method.GetCustomAttribute<BenchmarkAttribute>()!;
            MessagingParityAssertions.Require(
                attr.OperationsPerInvoke == A2AsterBatchBenchmarks.BatchSize,
                $"A2AsterBatchBenchmarks.{method.Name}: OperationsPerInvoke must be {A2AsterBatchBenchmarks.BatchSize}, got {attr.OperationsPerInvoke}.");
        }
    }

    private static async Task VerifyA1Async()
    {
        var bench = new A1AsterInMemoryBenchmarks();
        bench.Setup();
        try
        {
            await bench.NoiseFloor().ConfigureAwait(false);
            await bench.PublishConsume_Single().WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            bench.IterationCleanup();
            MessagingParityAssertions.Require(
                string.Equals(bench.ObservationProbe.ContentType, "application/json", StringComparison.Ordinal)
                && bench.ObservationProbe.BodyLength > 0,
                "A1: envelope observation mismatch after single-pass verification.");
        }
        finally
        {
            bench.Cleanup();
        }
    }

    private static async Task VerifyA2Async()
    {
        var bench = new A2AsterBatchBenchmarks();
        bench.Setup();
        try
        {
            await bench.NoiseFloor().ConfigureAwait(false);
            bench.IterationCleanup();

            await bench.SinglePublish_100().WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            bench.IterationCleanup();

            await bench.PublishBatch_100().WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            bench.IterationCleanup();
        }
        finally
        {
            bench.Cleanup();
        }
    }

    private static async Task VerifyA3Async()
    {
        var bench = new A3AsterEnvelopeBuildBenchmarks();
        bench.Setup();
        try
        {
            await bench.NoiseFloor().ConfigureAwait(false);
            var env = bench.EnvelopeBuildOnly();
            MessagingParityAssertions.Require(
                env.Body.Length > 0,
                "A3: EnvelopeBuildOnly returned empty body.");

            var marked = await bench.EnvelopeBuildAndNoOpOutboxStore().ConfigureAwait(false);
            MessagingParityAssertions.Require(marked, "A3: EnvelopeBuildAndNoOpOutboxStore returned false.");
            MessagingParityAssertions.Require(
                bench.OutboxStoreProbe.MarkPublishedCalls == 1,
                $"A3: expected 1 NoOpOutboxStore.MarkPublished call, observed {bench.OutboxStoreProbe.MarkPublishedCalls}.");
        }
        finally
        {
            bench.OutboxStoreProbe.ResetCallCounts();
            bench.Cleanup();
        }
    }

    private static void VerifyA4()
    {
        var bench = new A4AsterSerializerBenchmarks();
        bench.Setup();
        MessagingParityAssertions.Require(bench.NoiseFloor() == 0, "A4: NoiseFloor != 0.");

        var smallReflBytes = bench.Serialize_Small_Reflection();
        var smallSgBytes = bench.Serialize_Small_SourceGen();
        MessagingParityAssertions.Require(
            smallReflBytes.Length == bench.SmallPayloadBytesLength
            && smallReflBytes.Span.SequenceEqual(smallSgBytes.Span),
            "A4: small serialized bytes differ between reflection and source-gen.");

        var medReflBytes = bench.Serialize_Medium_Reflection();
        var medSgBytes = bench.Serialize_Medium_SourceGen();
        MessagingParityAssertions.Require(
            medReflBytes.Length == bench.MediumPayloadBytesLength
            && medReflBytes.Span.SequenceEqual(medSgBytes.Span),
            "A4: medium serialized bytes differ between reflection and source-gen.");

        MessagingParityAssertions.AssertEqualJson(
            (A4SerializerMessage)bench.Deserialize_Small_Reflection(),
            (A4SerializerMessage)bench.Deserialize_Small_SourceGen(),
            "A4-Small",
            "STJ-Reflection vs STJ-SourceGen");

        MessagingParityAssertions.AssertEqualJson(
            (A4SerializerMessage)bench.Deserialize_Medium_Reflection(),
            (A4SerializerMessage)bench.Deserialize_Medium_SourceGen(),
            "A4-Medium",
            "STJ-Reflection vs STJ-SourceGen");
    }

    private static async Task VerifyB1AsterAsync()
    {
        var bench = new B1AsterInProcessBenchmarks();
        bench.Setup();
        try
        {
            await bench.NoiseFloor().ConfigureAwait(false);
            await bench.PublishConsume_Default().WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            await bench.PublishConsume_ForceSerialize().WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            bench.IterationCleanup();
            MessagingParityAssertions.Require(
                bench.DefaultObservationProbe.BodyLength > 0 && bench.ForceObservationProbe.BodyLength > 0,
                "B1Aster: expected non-empty serialized envelopes for both variants.");
        }
        finally
        {
            bench.Cleanup();
        }
    }

    private static async Task VerifyB1MassTransitAsync()
    {
        var bench = new B1MassTransitInProcessBenchmarks();
        bench.Setup();
        try
        {
            await bench.NoiseFloor().ConfigureAwait(false);
            await bench.PublishConsume_Default().WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            await bench.PublishConsume_ForceSerialize().WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            bench.IterationCleanup();
            MessagingParityAssertions.Require(
                bench.DefaultObservationProbe.BodyLength > 0 && bench.ForceObservationProbe.BodyLength > 0,
                "B1MassTransit: expected non-empty serialized envelopes for both variants.");
        }
        finally
        {
            bench.Cleanup();
        }
    }

    private static async Task VerifyB1WolverineAsync()
    {
        var bench = new B1WolverineInProcessBenchmarks();
        bench.Setup();
        try
        {
            await bench.NoiseFloor().ConfigureAwait(false);
            await bench.PublishConsume_Default().WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            bench.IterationCleanup();
            MessagingParityAssertions.Require(
                bench.ObservationProbe.SerializedDataLength == 0
                && !string.IsNullOrWhiteSpace(bench.ObservationProbe.Destination),
                "B1Wolverine: expected local-queue CLR pass-through semantics.");
        }
        finally
        {
            bench.Cleanup();
        }
    }

    private static async Task VerifyB2AsterAsync()
    {
        var bench = new B2AsterMediatorWorkflowBenchmarks();
        bench.Setup();
        try
        {
            await bench.NoiseFloor().ConfigureAwait(false);
            await bench.Workflow_ThreeStep().WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            bench.IterationCleanup();
        }
        finally
        {
            bench.Cleanup();
        }
    }

    private static async Task VerifyB2MassTransitAsync()
    {
        var bench = new B2MassTransitMediatorWorkflowBenchmarks();
        bench.Setup();
        try
        {
            await bench.NoiseFloor().ConfigureAwait(false);
            await bench.Workflow_ThreeStep().WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            bench.IterationCleanup();
        }
        finally
        {
            bench.Cleanup();
        }
    }

    private static async Task VerifyB2WolverineAsync()
    {
        var bench = new B2WolverineMediatorWorkflowBenchmarks();
        bench.Setup();
        try
        {
            await bench.NoiseFloor().ConfigureAwait(false);
            await bench.Workflow_ThreeStep().WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            bench.IterationCleanup();
        }
        finally
        {
            bench.Cleanup();
        }
    }
}
