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

        AssertB1AndB2FairnessAttributes();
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

        var requiresIterationCleanup = benchmarkType != typeof(A3AsterEnvelopeBuildBenchmarks)
            && benchmarkType != typeof(A4AsterSerializerBenchmarks);

        var invocationCount = benchmarkType.GetCustomAttribute<InvocationCountAttribute>();
        if (requiresIterationCleanup)
        {
            var invocationJob = invocationCount?.Config.GetJobs().FirstOrDefault();
            MessagingParityAssertions.Require(
                invocationJob is not null && invocationJob.Run.InvocationCount > 0 && invocationJob.Run.UnrollFactor == 1,
                $"{benchmarkType.Name}: must specify explicit [InvocationCount(N, unrollFactor: 1)] (ADR-030 R30-6).");

            var hasCleanup = benchmarkType
                .GetMethods(BindingFlags.Public | BindingFlags.Instance)
                .Any(m => m.GetCustomAttribute<IterationCleanupAttribute>() is not null);
            MessagingParityAssertions.Require(
                hasCleanup,
                $"{benchmarkType.Name}: missing [IterationCleanup] latch assertion (ADR-030 R30-5).");
        }
        else
        {
            MessagingParityAssertions.Require(
                invocationCount is null,
                $"{benchmarkType.Name}: synchronous short-op benchmarks must let BenchmarkDotNet auto-tune InvocationCount and UnrollFactor (remove [InvocationCount]).");

            var hasPerIterationHooks = benchmarkType
                .GetMethods(BindingFlags.Public | BindingFlags.Instance)
                .Any(m => m.GetCustomAttribute<IterationSetupAttribute>() is not null
                          || m.GetCustomAttribute<IterationCleanupAttribute>() is not null);
            MessagingParityAssertions.Require(
                !hasPerIterationHooks,
                $"{benchmarkType.Name}: synchronous short-op benchmarks must not define [IterationSetup] or [IterationCleanup].");
        }

        var benchmarkMethods = benchmarkType
            .GetMethods(BindingFlags.Public | BindingFlags.Instance)
            .Where(m => m.GetCustomAttribute<BenchmarkAttribute>() is not null)
            .ToArray();

        MessagingParityAssertions.Require(
            benchmarkMethods.Any(m => string.Equals(m.Name, "NoiseFloor", StringComparison.Ordinal)),
            $"{benchmarkType.Name}: missing NoiseFloor [Benchmark] method (ADR-030 R30-6).");
    }

    private static void AssertB1AndB2FairnessAttributes()
    {
        Type[] b1Types =
        [
            typeof(B1AsterInProcessBenchmarks),
            typeof(B1MassTransitInProcessBenchmarks),
            typeof(B1WolverineInProcessBenchmarks),
        ];

        Type[] b2Types =
        [
            typeof(B2AsterMediatorWorkflowBenchmarks),
            typeof(B2MassTransitMediatorWorkflowBenchmarks),
            typeof(B2WolverineMediatorWorkflowBenchmarks),
        ];

        foreach (var type in b1Types)
        {
            AssertHasCategory(type, "B1");
            MessagingParityAssertions.Require(
                type.GetMethod("PublishConsume_Default", BindingFlags.Public | BindingFlags.Instance) is null,
                $"{type.Name}: legacy method name PublishConsume_Default must be replaced with honest transport/pass-through name.");
        }

        foreach (var type in b2Types)
        {
            AssertHasCategory(type, "B2");
        }

        AssertSingleHostPerTargetSetup(
            typeof(B1AsterInProcessBenchmarks),
            expectedDefaultTargets: [nameof(B1AsterInProcessBenchmarks.NoiseFloor), nameof(B1AsterInProcessBenchmarks.PublishConsume_Default_Serialized)],
            expectedForceTarget: nameof(B1AsterInProcessBenchmarks.PublishConsume_ForceSerialize));

        AssertSingleHostPerTargetSetup(
            typeof(B1MassTransitInProcessBenchmarks),
            expectedDefaultTargets: [nameof(B1MassTransitInProcessBenchmarks.NoiseFloor), nameof(B1MassTransitInProcessBenchmarks.PublishConsume_Default_Serialized)],
            expectedForceTarget: nameof(B1MassTransitInProcessBenchmarks.PublishConsume_ForceSerialize));

        MessagingParityAssertions.Require(
            typeof(B1WolverineInProcessBenchmarks).GetMethod(nameof(B1WolverineInProcessBenchmarks.PublishConsume_Default_ClrPassThrough)) is not null,
            $"{nameof(B1WolverineInProcessBenchmarks)}: missing PublishConsume_Default_ClrPassThrough.");
    }

    private static void AssertHasCategory(Type benchmarkType, string expectedCategory)
    {
        var classCategories = benchmarkType
            .GetCustomAttributes<BenchmarkCategoryAttribute>(inherit: true)
            .SelectMany(a => a.Categories)
            .ToHashSet(StringComparer.Ordinal);

        var benchmarkMethods = benchmarkType
            .GetMethods(BindingFlags.Public | BindingFlags.Instance)
            .Where(m => m.GetCustomAttribute<BenchmarkAttribute>() is not null)
            .ToArray();

        MessagingParityAssertions.Require(benchmarkMethods.Length > 0, $"{benchmarkType.Name}: no [Benchmark] methods found.");

        foreach (var method in benchmarkMethods)
        {
            var methodCategories = method
                .GetCustomAttributes<BenchmarkCategoryAttribute>(inherit: true)
                .SelectMany(a => a.Categories);

            var hasExpected = classCategories.Contains(expectedCategory)
                || methodCategories.Contains(expectedCategory, StringComparer.Ordinal);
            MessagingParityAssertions.Require(
                hasExpected,
                $"{benchmarkType.Name}.{method.Name}: missing [BenchmarkCategory(\"{expectedCategory}\")].");
        }
    }

    private static void AssertSingleHostPerTargetSetup(
        Type benchmarkType,
        string[] expectedDefaultTargets,
        string expectedForceTarget)
    {
        var methods = benchmarkType.GetMethods(BindingFlags.Public | BindingFlags.Instance);
        var setups = methods
            .Select(m => (Method: m, Attr: m.GetCustomAttribute<GlobalSetupAttribute>()))
            .Where(x => x.Attr is not null)
            .ToArray();
        var cleanups = methods
            .Select(m => (Method: m, Attr: m.GetCustomAttribute<GlobalCleanupAttribute>()))
            .Where(x => x.Attr is not null)
            .ToArray();

        MessagingParityAssertions.Require(
            setups.Length == 2 && cleanups.Length == 2,
            $"{benchmarkType.Name}: expected 2 targeted [GlobalSetup] and 2 targeted [GlobalCleanup] methods so only 1 host runs per measured process.");

        foreach (var (method, attr) in setups)
        {
            var targets = attr!.Targets ?? [];
            MessagingParityAssertions.Require(
                targets.Length > 0,
                $"{benchmarkType.Name}.{method.Name}: [GlobalSetup] must specify Target/Targets.");
        }

        foreach (var (method, attr) in cleanups)
        {
            var targets = attr!.Targets ?? [];
            MessagingParityAssertions.Require(
                targets.Length > 0,
                $"{benchmarkType.Name}.{method.Name}: [GlobalCleanup] must specify Target/Targets.");
        }

        var setupTargetSets = setups.Select(s => s.Attr!.Targets ?? []).ToArray();
        var cleanupTargetSets = cleanups.Select(c => c.Attr!.Targets ?? []).ToArray();

        MessagingParityAssertions.Require(
            setupTargetSets.Any(t => expectedDefaultTargets.All(e => t.Contains(e, StringComparer.Ordinal)))
            && setupTargetSets.Any(t => t.SequenceEqual([expectedForceTarget], StringComparer.Ordinal)),
            $"{benchmarkType.Name}: [GlobalSetup] targets must isolate Default (+NoiseFloor) and ForceSerialize hosts.");

        MessagingParityAssertions.Require(
            cleanupTargetSets.Any(t => expectedDefaultTargets.All(e => t.Contains(e, StringComparer.Ordinal)))
            && cleanupTargetSets.Any(t => t.SequenceEqual([expectedForceTarget], StringComparer.Ordinal)),
            $"{benchmarkType.Name}: [GlobalCleanup] targets must isolate Default (+NoiseFloor) and ForceSerialize hosts.");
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
            MessagingParityAssertions.Require(
                !bench.ObservationProbe.ShouldInspectEnvelope,
                "A1: ShouldInspectEnvelope must be disabled after GlobalSetup before measurement.");
            MessagingParityAssertions.Require(
                bench.LastIdleAllocBytesPerMs >= 0 && double.IsFinite(bench.LastIdleAllocBytesPerMs),
                "A1: idleAllocBytesPerMs must be measured in GlobalSetup.");

            var setupBodyLen = bench.ObservationProbe.BodyLength;
            await bench.NoiseFloor().ConfigureAwait(false);
            await bench.PublishConsume_Single().WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            bench.IterationCleanup();
            MessagingParityAssertions.Require(
                string.Equals(bench.ObservationProbe.ContentType, "application/json", StringComparison.Ordinal)
                && bench.ObservationProbe.BodyLength == setupBodyLen
                && setupBodyLen > 0,
                "A1: envelope observation mismatch or mutated while inspection disabled.");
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
            MessagingParityAssertions.Require(
                bench.LastIdleAllocBytesPerMs >= 0 && double.IsFinite(bench.LastIdleAllocBytesPerMs),
                "A2: idleAllocBytesPerMs must be measured in GlobalSetup.");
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
            MessagingParityAssertions.Require(
                bench.LastIdleAllocBytesPerMs >= 0 && double.IsFinite(bench.LastIdleAllocBytesPerMs),
                "A3: idleAllocBytesPerMs must be measured in GlobalSetup.");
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
        var smallNewtonBytes = bench.Serialize_Small_Newtonsoft();
        var smallDirectBytes = bench.Baseline_StjDirect();
        MessagingParityAssertions.Require(
            smallReflBytes.Length == bench.SmallPayloadBytesLength
            && smallReflBytes.Span.SequenceEqual(smallSgBytes.Span)
            && smallReflBytes.Span.SequenceEqual(smallDirectBytes),
            "A4: small serialized bytes differ between reflection, source-gen, and Baseline_StjDirect.");
        MessagingParityAssertions.Require(
            smallNewtonBytes.Length == bench.SmallNewtonsoftPayloadBytesLength && smallNewtonBytes.Length > 0,
            "A4: small Newtonsoft serialized bytes length mismatch.");

        var medReflBytes = bench.Serialize_Medium_Reflection();
        var medSgBytes = bench.Serialize_Medium_SourceGen();
        var medNewtonBytes = bench.Serialize_Medium_Newtonsoft();
        MessagingParityAssertions.Require(
            medReflBytes.Length == bench.MediumPayloadBytesLength
            && medReflBytes.Span.SequenceEqual(medSgBytes.Span),
            "A4: medium serialized bytes differ between reflection and source-gen.");
        MessagingParityAssertions.Require(
            medNewtonBytes.Length == bench.MediumNewtonsoftPayloadBytesLength && medNewtonBytes.Length > 0,
            "A4: medium Newtonsoft serialized bytes length mismatch.");

        var smallReflObj = (A4SerializerMessage)bench.Deserialize_Small_Reflection();
        var smallSgObj = (A4SerializerMessage)bench.Deserialize_Small_SourceGen();
        var smallNewtonObj = (A4SerializerMessage)bench.Deserialize_Small_Newtonsoft();
        MessagingParityAssertions.AssertEqualJson(smallReflObj, smallSgObj, "A4-Small", "STJ-Reflection vs STJ-SourceGen");
        MessagingParityAssertions.AssertEqualJson(smallReflObj, smallNewtonObj, "A4-Small", "STJ-Reflection vs Newtonsoft");

        var medReflObj = (A4SerializerMessage)bench.Deserialize_Medium_Reflection();
        var medSgObj = (A4SerializerMessage)bench.Deserialize_Medium_SourceGen();
        var medNewtonObj = (A4SerializerMessage)bench.Deserialize_Medium_Newtonsoft();
        MessagingParityAssertions.AssertEqualJson(medReflObj, medSgObj, "A4-Medium", "STJ-Reflection vs STJ-SourceGen");
        MessagingParityAssertions.AssertEqualJson(medReflObj, medNewtonObj, "A4-Medium", "STJ-Reflection vs Newtonsoft");
    }

    private static async Task VerifyB1AsterAsync()
    {
        var bench = new B1AsterInProcessBenchmarks();
        bench.SetupDefault();
        try
        {
            MessagingParityAssertions.Require(bench.HasLiveHost, "B1Aster(Default): host should be live after SetupDefault.");
            MessagingParityAssertions.Require(
                !bench.ObservationProbe.ShouldInspectEnvelope,
                "B1Aster(Default): ShouldInspectEnvelope must be disabled after GlobalSetup.");
            MessagingParityAssertions.Require(
                bench.LastIdleAllocBytesPerMs >= 0 && double.IsFinite(bench.LastIdleAllocBytesPerMs),
                "B1Aster(Default): idleAllocBytesPerMs must be measured in GlobalSetup.");

            await bench.NoiseFloor().ConfigureAwait(false);
            await bench.PublishConsume_Default_Serialized().WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            bench.IterationCleanup();
            MessagingParityAssertions.Require(
                bench.ObservationProbe.BodyLength > 0,
                "B1Aster(Default): expected non-empty serialized envelope.");
        }
        finally
        {
            bench.CleanupDefault();
        }

        MessagingParityAssertions.Require(!bench.HasLiveHost, "B1Aster(Default): host must be stopped and cleared after CleanupDefault.");

        bench.SetupForceSerialize();
        try
        {
            MessagingParityAssertions.Require(bench.HasLiveHost, "B1Aster(ForceSerialize): host should be live after SetupForceSerialize.");
            MessagingParityAssertions.Require(
                !bench.ObservationProbe.ShouldInspectEnvelope,
                "B1Aster(ForceSerialize): ShouldInspectEnvelope must be disabled after GlobalSetup.");
            MessagingParityAssertions.Require(
                bench.LastIdleAllocBytesPerMs >= 0 && double.IsFinite(bench.LastIdleAllocBytesPerMs),
                "B1Aster(ForceSerialize): idleAllocBytesPerMs must be measured in GlobalSetup.");

            await bench.PublishConsume_ForceSerialize().WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            bench.IterationCleanup();
            MessagingParityAssertions.Require(
                bench.ObservationProbe.BodyLength > 0,
                "B1Aster(ForceSerialize): expected non-empty serialized envelope.");
        }
        finally
        {
            bench.CleanupForceSerialize();
        }

        MessagingParityAssertions.Require(!bench.HasLiveHost, "B1Aster(ForceSerialize): host must be stopped and cleared after CleanupForceSerialize.");
    }

    private static async Task VerifyB1MassTransitAsync()
    {
        var bench = new B1MassTransitInProcessBenchmarks();
        bench.SetupDefault();
        try
        {
            MessagingParityAssertions.Require(bench.HasLiveHost, "B1MassTransit(Default): host should be live after SetupDefault.");
            MessagingParityAssertions.Require(
                !bench.ObservationProbe.ShouldInspectEnvelope,
                "B1MassTransit(Default): ShouldInspectEnvelope must be disabled after GlobalSetup.");
            MessagingParityAssertions.Require(
                bench.LastIdleAllocBytesPerMs >= 0 && double.IsFinite(bench.LastIdleAllocBytesPerMs),
                "B1MassTransit(Default): idleAllocBytesPerMs must be measured in GlobalSetup.");

            await bench.NoiseFloor().ConfigureAwait(false);
            await bench.PublishConsume_Default_Serialized().WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            bench.IterationCleanup();
            MessagingParityAssertions.Require(
                bench.ObservationProbe.BodyLength > 0,
                "B1MassTransit(Default): expected non-empty serialized envelope.");
        }
        finally
        {
            bench.CleanupDefault();
        }

        MessagingParityAssertions.Require(!bench.HasLiveHost, "B1MassTransit(Default): host must be stopped and cleared after CleanupDefault.");

        bench.SetupForceSerialize();
        try
        {
            MessagingParityAssertions.Require(bench.HasLiveHost, "B1MassTransit(ForceSerialize): host should be live after SetupForceSerialize.");
            MessagingParityAssertions.Require(
                !bench.ObservationProbe.ShouldInspectEnvelope,
                "B1MassTransit(ForceSerialize): ShouldInspectEnvelope must be disabled after GlobalSetup.");
            MessagingParityAssertions.Require(
                bench.LastIdleAllocBytesPerMs >= 0 && double.IsFinite(bench.LastIdleAllocBytesPerMs),
                "B1MassTransit(ForceSerialize): idleAllocBytesPerMs must be measured in GlobalSetup.");

            await bench.PublishConsume_ForceSerialize().WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            bench.IterationCleanup();
            MessagingParityAssertions.Require(
                bench.ObservationProbe.BodyLength > 0,
                "B1MassTransit(ForceSerialize): expected non-empty serialized envelope.");
        }
        finally
        {
            bench.CleanupForceSerialize();
        }

        MessagingParityAssertions.Require(!bench.HasLiveHost, "B1MassTransit(ForceSerialize): host must be stopped and cleared after CleanupForceSerialize.");
    }

    private static async Task VerifyB1WolverineAsync()
    {
        var bench = new B1WolverineInProcessBenchmarks();
        bench.Setup();
        try
        {
            MessagingParityAssertions.Require(
                !bench.ObservationProbe.ShouldInspectEnvelope,
                "B1Wolverine: ShouldInspectEnvelope must be disabled after GlobalSetup.");
            MessagingParityAssertions.Require(
                bench.LastIdleAllocBytesPerMs >= 0 && double.IsFinite(bench.LastIdleAllocBytesPerMs),
                "B1Wolverine: idleAllocBytesPerMs must be measured in GlobalSetup.");
            MessagingParityAssertions.Require(
                B1WolverineHandler.HasSerializedDataIfAnyProperty,
                "B1Wolverine: Envelope.SerializedDataIfAny property must exist so CLR pass-through check is non-vacuous.");

            await bench.NoiseFloor().ConfigureAwait(false);
            await bench.PublishConsume_Default_ClrPassThrough().WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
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
            MessagingParityAssertions.Require(
                bench.LastIdleAllocBytesPerMs >= 0 && double.IsFinite(bench.LastIdleAllocBytesPerMs),
                "B2Aster: idleAllocBytesPerMs must be measured in GlobalSetup.");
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
            MessagingParityAssertions.Require(
                bench.LastIdleAllocBytesPerMs >= 0 && double.IsFinite(bench.LastIdleAllocBytesPerMs),
                "B2MassTransit: idleAllocBytesPerMs must be measured in GlobalSetup.");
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
            MessagingParityAssertions.Require(
                bench.LastIdleAllocBytesPerMs >= 0 && double.IsFinite(bench.LastIdleAllocBytesPerMs),
                "B2Wolverine: idleAllocBytesPerMs must be measured in GlobalSetup.");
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
