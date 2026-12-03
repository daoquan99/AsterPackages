using Aster.Messaging.Persistence;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Messaging.Persistence.ConformanceTests;

/// <summary>
/// Abstract provider conformance contract for <see cref="IOutboxStore"/> (tech-design-p10 §5.6).
/// </summary>
public abstract class OutboxStoreConformanceTests
{
    protected abstract Task<IOutboxStore> CreateStoreAsync(CancellationToken cancellationToken = default);

    protected abstract Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default);

    protected abstract Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default);

    protected abstract Task AdvanceDbClockAsync(
        TimeSpan delta,
        IReadOnlyCollection<Guid>? deliveryIds = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Controls whether each claimed delivery is expected to have a distinct lease token.
    /// Leave <see langword="true"/> for stores using per-delivery tokens; override to <see langword="false"/> ONLY
    /// for stores that issue batch-scoped lease tokens shared across deliveries claimed in the same batch (e.g. MongoDB).
    /// </summary>
    protected virtual bool LeaseTokenIsPerDelivery => true;

    [Fact]
    public async Task MarkPublishedBatch_AfterLeaseReclaim_StaleTokenReturnsLost()
    {
        var baseStore = await CreateStoreAsync();
        if (baseStore is not IOutboxBatchStore batchStore)
        {
            return;
        }

        var t0 = DateTime.UtcNow.AddSeconds(-30);
        var seedA = new OutboxSeed
        {
            MessageId = $"reclaim-batch-a-{Guid.NewGuid():N}",
            TransportName = "mem",
            NextAttemptAtUtc = t0,
        };
        var seedB = new OutboxSeed
        {
            MessageId = $"reclaim-batch-b-{Guid.NewGuid():N}",
            TransportName = "mem",
            NextAttemptAtUtc = t0.AddSeconds(1),
        };
        await SeedAsync([seedA, seedB]);

        var initial = await baseStore.Claim(10, TimeSpan.FromMinutes(2), ["mem"]);
        var firstClaimA = initial.Single(c => c.DeliveryId == seedA.DeliveryId);
        var firstClaimB = initial.Single(c => c.DeliveryId == seedB.DeliveryId);

        // Expire seedA's lease and reclaim it while leaving seedB under its original valid lease.
        await AdvanceDbClockAsync(TimeSpan.FromMinutes(10), [seedA.DeliveryId]);
        var reclaimed = await baseStore.Claim(10, TimeSpan.FromMinutes(5), ["mem"]);
        var secondClaimA = Assert.Single(reclaimed, c => c.DeliveryId == seedA.DeliveryId);
        Assert.NotEqual(firstClaimA.LeaseToken, secondClaimA.LeaseToken);

        // Submitting seedA's stale pre-reclaim token alongside seedB's live token must reject only seedA.
        var lost = await batchStore.MarkPublishedBatch(
        [
            new OutboxLeaseRef(seedA.DeliveryId, firstClaimA.LeaseToken),
            new OutboxLeaseRef(seedB.DeliveryId, firstClaimB.LeaseToken),
        ]);

        var lostId = Assert.Single(lost);
        Assert.Equal(seedA.DeliveryId, lostId);

        var snapA = await ReadDeliveryAsync(seedA.DeliveryId);
        var snapB = await ReadDeliveryAsync(seedB.DeliveryId);
        Assert.NotNull(snapA);
        Assert.NotNull(snapB);
        Assert.Equal(OutboxDeliveryStatus.Leased, snapA.Status);
        Assert.Equal(secondClaimA.LeaseToken, snapA.LeaseToken);
        Assert.Equal(OutboxDeliveryStatus.Published, snapB.Status);
    }

    [Fact]
    public async Task Claim_SkipsLocked_NoDoubleClaim_Concurrent8()
    {
        const int workerCount = 8;
        const int totalRows = 160;
        var seeds = Enumerable.Range(0, totalRows)
            .Select(i => new OutboxSeed
            {
                MessageId = $"conc-claim-{i:D4}-{Guid.NewGuid():N}",
                TransportName = "mem",
                NextAttemptAtUtc = DateTime.UtcNow.AddSeconds(-5),
                CreatedAtUtc = DateTime.UtcNow.AddSeconds(-10),
            })
            .ToArray();

        await SeedAsync(seeds);

        var store = await CreateStoreAsync();
        var claimed = new System.Collections.Concurrent.ConcurrentBag<(Guid DeliveryId, Guid LeaseToken, int BatchIndex)>();
        var batchCounter = 0;
        using var barrier = new Barrier(workerCount);

        var workers = Enumerable.Range(0, workerCount).Select(_ => Task.Run(async () =>
        {
            Assert.True(barrier.SignalAndWait(TimeSpan.FromSeconds(15)));

            while (true)
            {
                var batch = await store.Claim(10, TimeSpan.FromMinutes(5), ["mem"]);
                if (batch.Count == 0)
                {
                    break;
                }

                var batchIndex = Interlocked.Increment(ref batchCounter);
                foreach (var item in batch)
                {
                    claimed.Add((item.DeliveryId, item.LeaseToken, batchIndex));
                }
            }
        }));

        await Task.WhenAll(workers);

        Assert.Equal(totalRows, claimed.Count);
        Assert.Equal(totalRows, claimed.Select(x => x.DeliveryId).Distinct().Count());
        if (LeaseTokenIsPerDelivery)
        {
            Assert.Equal(totalRows, claimed.Select(x => x.LeaseToken).Distinct().Count());
        }
        else
        {
            var batches = claimed.GroupBy(x => x.BatchIndex).ToList();
            Assert.All(batches, g => Assert.Single(g.Select(x => x.LeaseToken).Distinct()));
            var batchTokenSets = batches.Select(g => g.Select(x => x.LeaseToken).Distinct().Single()).ToList();
            Assert.Equal(batches.Count, batchTokenSets.Distinct().Count());
        }

        foreach (var (deliveryId, leaseToken, _) in claimed)
        {
            var snap = await ReadDeliveryAsync(deliveryId);
            Assert.NotNull(snap);
            Assert.Equal(OutboxDeliveryStatus.Leased, snap.Status);
            Assert.Equal(1, snap.AttemptCount);
            Assert.Equal(leaseToken, snap.LeaseToken);
        }
    }

    [Fact]
    public async Task Claim_OrderByNextAttemptThenCreated()
    {
        var t0 = new DateTime(2025, 1, 1, 10, 0, 0, DateTimeKind.Utc);
        var seedC = new OutboxSeed
        {
            MessageId = $"ord-c-{Guid.NewGuid():N}",
            TransportName = "mem",
            NextAttemptAtUtc = t0.AddSeconds(10),
            CreatedAtUtc = t0.AddSeconds(1),
        };
        var seedB = new OutboxSeed
        {
            MessageId = $"ord-b-{Guid.NewGuid():N}",
            TransportName = "mem",
            NextAttemptAtUtc = t0.AddSeconds(5),
            CreatedAtUtc = t0.AddSeconds(20),
        };
        var seedA = new OutboxSeed
        {
            MessageId = $"ord-a-{Guid.NewGuid():N}",
            TransportName = "mem",
            NextAttemptAtUtc = t0.AddSeconds(5),
            CreatedAtUtc = t0.AddSeconds(10),
        };

        await SeedAsync([seedC, seedB, seedA]);

        var store = await CreateStoreAsync();
        var batch = await store.Claim(10, TimeSpan.FromMinutes(5), ["mem"]);

        Assert.Equal(3, batch.Count);
        Assert.Equal([seedA.DeliveryId, seedB.DeliveryId, seedC.DeliveryId], batch.Select(x => x.DeliveryId).ToArray());
    }

    [Fact]
    public async Task Claim_ExpiredLease_Reclaimable_AttemptIncremented()
    {
        var seed = new OutboxSeed
        {
            MessageId = $"exp-{Guid.NewGuid():N}",
            TransportName = "mem",
            NextAttemptAtUtc = DateTime.UtcNow.AddSeconds(-5),
            CreatedAtUtc = DateTime.UtcNow.AddSeconds(-10),
        };
        await SeedAsync([seed]);

        var store = await CreateStoreAsync();
        var first = Assert.Single(await store.Claim(1, TimeSpan.FromMinutes(5), ["mem"]));
        Assert.Equal(1, first.AttemptCount);

        // Live lease cannot be claimed again.
        Assert.Empty(await store.Claim(1, TimeSpan.FromMinutes(5), ["mem"]));

        // Expire lease directly in DB without waiting (R10-15).
        await AdvanceDbClockAsync(TimeSpan.FromMinutes(10), [first.DeliveryId]);

        var second = Assert.Single(await store.Claim(1, TimeSpan.FromMinutes(5), ["mem"]));
        Assert.Equal(first.DeliveryId, second.DeliveryId);
        Assert.Equal(2, second.AttemptCount);
        Assert.NotEqual(first.LeaseToken, second.LeaseToken);
    }

    [Fact]
    public async Task Mark_Reschedule_DeadLetter_Release_StaleToken_ReturnsFalse()
    {
        var seeds = new[]
        {
            new OutboxSeed { MessageId = $"stale-1-{Guid.NewGuid():N}", TransportName = "mem", NextAttemptAtUtc = DateTime.UtcNow.AddSeconds(-5) },
            new OutboxSeed { MessageId = $"stale-2-{Guid.NewGuid():N}", TransportName = "mem", NextAttemptAtUtc = DateTime.UtcNow.AddSeconds(-5) },
            new OutboxSeed { MessageId = $"stale-3-{Guid.NewGuid():N}", TransportName = "mem", NextAttemptAtUtc = DateTime.UtcNow.AddSeconds(-5) },
            new OutboxSeed { MessageId = $"stale-4-{Guid.NewGuid():N}", TransportName = "mem", NextAttemptAtUtc = DateTime.UtcNow.AddSeconds(-5) },
        };
        await SeedAsync(seeds);

        var store = await CreateStoreAsync();
        var claimed = await store.Claim(10, TimeSpan.FromMinutes(5), ["mem"]);
        Assert.Equal(4, claimed.Count);

        // Expire leases and re-claim so old tokens are stale.
        await AdvanceDbClockAsync(TimeSpan.FromMinutes(10), claimed.Select(c => c.DeliveryId).ToArray());
        var reclaimed = await store.Claim(10, TimeSpan.FromMinutes(5), ["mem"]);
        Assert.Equal(4, reclaimed.Count);

        var staleByDelivery = claimed.ToDictionary(c => c.DeliveryId);
        var activeByDelivery = reclaimed.ToDictionary(c => c.DeliveryId);

        // All 4 operations with stale tokens must return false.
        Assert.False(await store.MarkPublished(seeds[0].DeliveryId, staleByDelivery[seeds[0].DeliveryId].LeaseToken));
        Assert.False(await store.Reschedule(seeds[1].DeliveryId, staleByDelivery[seeds[1].DeliveryId].LeaseToken, TimeSpan.FromSeconds(30), "stale"));
        Assert.False(await store.MarkDeadLettered(seeds[2].DeliveryId, staleByDelivery[seeds[2].DeliveryId].LeaseToken, "stale"));
        Assert.False(await store.ReleaseLease(seeds[3].DeliveryId, staleByDelivery[seeds[3].DeliveryId].LeaseToken));

        // Active tokens succeed with expected column effects.
        Assert.True(await store.MarkPublished(seeds[0].DeliveryId, activeByDelivery[seeds[0].DeliveryId].LeaseToken));
        var pubSnap = await ReadDeliveryAsync(seeds[0].DeliveryId);
        Assert.NotNull(pubSnap);
        Assert.Equal(OutboxDeliveryStatus.Published, pubSnap.Status);
        Assert.NotNull(pubSnap.PublishedAtUtc);
        Assert.Null(pubSnap.LeaseToken);
        Assert.Null(pubSnap.LeaseUntilUtc);
        Assert.Null(pubSnap.LastError);

        Assert.True(await store.Reschedule(seeds[1].DeliveryId, activeByDelivery[seeds[1].DeliveryId].LeaseToken, TimeSpan.FromSeconds(60), "transient-err"));
        var reschedSnap = await ReadDeliveryAsync(seeds[1].DeliveryId);
        Assert.NotNull(reschedSnap);
        Assert.Equal(OutboxDeliveryStatus.Pending, reschedSnap.Status);
        Assert.Null(reschedSnap.LeaseToken);
        Assert.Null(reschedSnap.LeaseUntilUtc);
        Assert.Equal("transient-err", reschedSnap.LastError);

        Assert.True(await store.MarkDeadLettered(seeds[2].DeliveryId, activeByDelivery[seeds[2].DeliveryId].LeaseToken, "fatal-err"));
        var dlqSnap = await ReadDeliveryAsync(seeds[2].DeliveryId);
        Assert.NotNull(dlqSnap);
        Assert.Equal(OutboxDeliveryStatus.DeadLettered, dlqSnap.Status);
        Assert.NotNull(dlqSnap.DeadLetteredAtUtc);
        Assert.Null(dlqSnap.LeaseToken);
        Assert.Null(dlqSnap.LeaseUntilUtc);
        Assert.Equal("fatal-err", dlqSnap.LastError);

        Assert.True(await store.ReleaseLease(seeds[3].DeliveryId, activeByDelivery[seeds[3].DeliveryId].LeaseToken));
        var relSnap = await ReadDeliveryAsync(seeds[3].DeliveryId);
        Assert.NotNull(relSnap);
        Assert.Equal(OutboxDeliveryStatus.Pending, relSnap.Status);
        Assert.Equal(1, relSnap.AttemptCount); // 2 claims - 1 release = 1
        Assert.Null(relSnap.LeaseToken);
        Assert.Null(relSnap.LeaseUntilUtc);
    }
}
