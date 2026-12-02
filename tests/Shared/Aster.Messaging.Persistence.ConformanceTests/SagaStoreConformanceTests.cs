using Aster.Messaging.Sagas;

namespace Aster.Messaging.Persistence.ConformanceTests;

/// <summary>
/// Abstract provider conformance contract for <see cref="ISagaStore"/> (tech-design-p10 §5.6).
/// </summary>
public abstract class SagaStoreConformanceTests
{
    public sealed class ConformanceSagaState
    {
        public string OrderNumber { get; set; } = string.Empty;
        public bool StepACompleted { get; set; }
        public bool StepBCompleted { get; set; }
        public int TotalSteps { get; set; }
    }

    public sealed class ConformanceSagaMarker;

    protected abstract Task<ISagaStore> CreateStoreAsync(
        IReadOnlyCollection<Type> sagaTypes,
        CancellationToken cancellationToken = default);

    [Fact]
    public async Task Saga_ConcurrentEvents_NoLostUpdate()
    {
        var correlationId = $"corr-conc-{Guid.NewGuid():N}";
        var seedStore = await CreateStoreAsync([typeof(ConformanceSagaMarker)]);
        await seedStore.Insert(
            new SagaInstance<ConformanceSagaState>(
                "conformance-saga",
                correlationId,
                "active",
                new ConformanceSagaState { OrderNumber = "ORD-RACE" },
                completedAtUtc: null,
                concurrencyToken: null),
            CancellationToken.None);

        using var barrier = new Barrier(2);
        var conflicts = 0;

        async Task<bool> RunWorkerAsync(bool stepA)
        {
            var barrierPassed = false;
            for (var attempt = 1; attempt <= 6; attempt++)
            {
                var store = await CreateStoreAsync([typeof(ConformanceSagaMarker)]);
                var inst = await store.Load<ConformanceSagaState>("conformance-saga", correlationId, CancellationToken.None);
                Assert.NotNull(inst);

                if (!barrierPassed)
                {
                    barrierPassed = true;
                    Assert.True(barrier.SignalAndWait(TimeSpan.FromSeconds(10)));
                }

                if (stepA)
                {
                    inst.Data.StepACompleted = true;
                }
                else
                {
                    inst.Data.StepBCompleted = true;
                }

                inst.Data.TotalSteps++;

                try
                {
                    await store.Update(inst, CancellationToken.None);
                    return true;
                }
                catch (SagaConcurrencyException)
                {
                    Interlocked.Increment(ref conflicts);
                }
            }

            return false;
        }

        var results = await Task.WhenAll(
            Task.Run(() => RunWorkerAsync(stepA: true)),
            Task.Run(() => RunWorkerAsync(stepA: false)));

        Assert.All(results, Assert.True);
        Assert.Equal(1, Volatile.Read(ref conflicts));

        var verifyStore = await CreateStoreAsync([typeof(ConformanceSagaMarker)]);
        var final = await verifyStore.Load<ConformanceSagaState>("conformance-saga", correlationId, CancellationToken.None);
        Assert.NotNull(final);
        Assert.True(final.Data.StepACompleted);
        Assert.True(final.Data.StepBCompleted);
        Assert.Equal(2, final.Data.TotalSteps);
    }

    [Fact]
    public async Task Saga_DuplicateStart_ConcurrencyException()
    {
        var correlationId = $"corr-dup-{Guid.NewGuid():N}";
        using var barrier = new Barrier(2);
        var succeeded = 0;
        var conflicts = 0;

        async Task RaceInsertAsync()
        {
            var store = await CreateStoreAsync([typeof(ConformanceSagaMarker)]);
            var instance = new SagaInstance<ConformanceSagaState>(
                "conformance-saga",
                correlationId,
                SagaStates.Initial,
                new ConformanceSagaState { OrderNumber = "ORD-DUP" },
                completedAtUtc: null,
                concurrencyToken: null);

            Assert.True(barrier.SignalAndWait(TimeSpan.FromSeconds(10)));
            try
            {
                await store.Insert(instance, CancellationToken.None);
                Interlocked.Increment(ref succeeded);
            }
            catch (SagaConcurrencyException)
            {
                Interlocked.Increment(ref conflicts);
            }
        }

        await Task.WhenAll(Task.Run(RaceInsertAsync), Task.Run(RaceInsertAsync));

        Assert.Equal(1, succeeded);
        Assert.Equal(1, conflicts);
    }
}
