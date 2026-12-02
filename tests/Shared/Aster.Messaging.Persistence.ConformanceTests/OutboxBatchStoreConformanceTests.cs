using Aster.Messaging.Persistence;

namespace Aster.Messaging.Persistence.ConformanceTests;

/// <summary>
/// Abstract provider conformance contract for <see cref="IOutboxBatchStore"/> (tech-design-p10 §5.6).
/// </summary>
public abstract class OutboxBatchStoreConformanceTests
{
    protected abstract Task<(IOutboxStore Store, IOutboxBatchStore BatchStore)> CreateStoreAsync(
        CancellationToken cancellationToken = default);

    protected abstract Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default);

    protected abstract Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default);

    [Fact]
    public async Task MarkPublishedBatch_MixedValidAndStale_ReturnsOnlyLost()
    {
        var seeds = new[]
        {
            new OutboxSeed { MessageId = $"mb-1-{Guid.NewGuid():N}", TransportName = "mem", NextAttemptAtUtc = DateTime.UtcNow.AddSeconds(-5) },
            new OutboxSeed { MessageId = $"mb-2-{Guid.NewGuid():N}", TransportName = "mem", NextAttemptAtUtc = DateTime.UtcNow.AddSeconds(-5) },
            new OutboxSeed { MessageId = $"mb-3-{Guid.NewGuid():N}", TransportName = "mem", NextAttemptAtUtc = DateTime.UtcNow.AddSeconds(-5) },
        };
        await SeedAsync(seeds);

        var (store, batchStore) = await CreateStoreAsync();
        var claimed = await store.Claim(10, TimeSpan.FromSeconds(30), ["mem"]);
        var map = claimed.ToDictionary(c => c.DeliveryId);

        var idValid = seeds[0].DeliveryId;
        var idStaleToken = seeds[1].DeliveryId;
        var idNotLeased = seeds[2].DeliveryId;
        var idMissing = Guid.NewGuid();

        Assert.True(await store.ReleaseLease(idNotLeased, map[idNotLeased].LeaseToken));

        var lost = await batchStore.MarkPublishedBatch(
        [
            new OutboxLeaseRef(idValid, map[idValid].LeaseToken),
            new OutboxLeaseRef(idStaleToken, Guid.NewGuid()),
            new OutboxLeaseRef(idNotLeased, map[idNotLeased].LeaseToken),
            new OutboxLeaseRef(idMissing, Guid.NewGuid()),
        ]);

        Assert.Equal(3, lost.Count);
        Assert.DoesNotContain(idValid, lost);
        Assert.Contains(idStaleToken, lost);
        Assert.Contains(idNotLeased, lost);
        Assert.Contains(idMissing, lost);

        var validSnap = await ReadDeliveryAsync(idValid);
        Assert.NotNull(validSnap);
        Assert.Equal(OutboxDeliveryStatus.Published, validSnap.Status);

        // Bounds checks per §1.4
        Assert.Empty(await batchStore.MarkPublishedBatch(Array.Empty<OutboxLeaseRef>()));
        await Assert.ThrowsAsync<ArgumentNullException>(() => batchStore.MarkPublishedBatch(null!));
        var over5000 = Enumerable.Range(0, 5001).Select(_ => new OutboxLeaseRef(Guid.NewGuid(), Guid.NewGuid())).ToArray();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => batchStore.MarkPublishedBatch(over5000));
    }

    [Fact]
    public async Task MarkPublishedBatch_SameEffectsAsSingle()
    {
        var sSingle = new OutboxSeed
        {
            MessageId = $"eff-single-{Guid.NewGuid():N}",
            TransportName = "mem",
            NextAttemptAtUtc = DateTime.UtcNow.AddSeconds(-5),
            LastError = "previous-error",
        };
        var sBatch = new OutboxSeed
        {
            MessageId = $"eff-batch-{Guid.NewGuid():N}",
            TransportName = "mem",
            NextAttemptAtUtc = DateTime.UtcNow.AddSeconds(-5),
            LastError = "previous-error",
        };
        await SeedAsync([sSingle, sBatch]);

        var (store, batchStore) = await CreateStoreAsync();
        var claimed = await store.Claim(10, TimeSpan.FromSeconds(30), ["mem"]);
        var map = claimed.ToDictionary(c => c.DeliveryId);

        Assert.True(await store.MarkPublished(sSingle.DeliveryId, map[sSingle.DeliveryId].LeaseToken));
        Assert.Empty(await batchStore.MarkPublishedBatch([new OutboxLeaseRef(sBatch.DeliveryId, map[sBatch.DeliveryId].LeaseToken)]));

        var singleSnap = await ReadDeliveryAsync(sSingle.DeliveryId);
        var batchSnap = await ReadDeliveryAsync(sBatch.DeliveryId);
        Assert.NotNull(singleSnap);
        Assert.NotNull(batchSnap);

        Assert.Equal(OutboxDeliveryStatus.Published, singleSnap.Status);
        Assert.Equal(OutboxDeliveryStatus.Published, batchSnap.Status);
        Assert.NotNull(singleSnap.PublishedAtUtc);
        Assert.NotNull(batchSnap.PublishedAtUtc);
        Assert.Null(singleSnap.LeaseToken);
        Assert.Null(batchSnap.LeaseToken);
        Assert.Null(singleSnap.LeaseUntilUtc);
        Assert.Null(batchSnap.LeaseUntilUtc);
        Assert.Null(singleSnap.LastError);
        Assert.Null(batchSnap.LastError);
    }

    [Fact]
    public async Task MarkPublishedBatch_PaddingRowsNeverMatch()
    {
        var forgedEmpty = new OutboxSeed
        {
            OutboxMessageId = Guid.Empty,
            DeliveryId = Guid.Empty,
            MessageId = $"pad-empty-{Guid.NewGuid():N}",
            TransportName = "other",
            Status = OutboxDeliveryStatus.Leased,
            AttemptCount = 1,
            LeaseToken = Guid.Empty,
            LeaseUntilUtc = DateTime.UtcNow.AddMinutes(5),
            NextAttemptAtUtc = DateTime.UtcNow.AddMinutes(5),
        };

        var validSeeds = Enumerable.Range(0, 505)
            .Select(i => new OutboxSeed
            {
                MessageId = $"chunk-{i:D4}-{Guid.NewGuid():N}",
                TransportName = "mem",
                NextAttemptAtUtc = DateTime.UtcNow.AddSeconds(-5),
            })
            .ToArray();

        await SeedAsync([forgedEmpty, .. validSeeds]);

        var (store, batchStore) = await CreateStoreAsync();
        var claimed = new List<ClaimedOutboxDelivery>(505);
        while (claimed.Count < 505)
        {
            var page = await store.Claim(200, TimeSpan.FromMinutes(2), ["mem"]);
            if (page.Count == 0)
            {
                break;
            }

            claimed.AddRange(page);
        }

        Assert.Equal(505, claimed.Count);

        var lost3 = await batchStore.MarkPublishedBatch(
            claimed.Take(3).Select(c => new OutboxLeaseRef(c.DeliveryId, c.LeaseToken)).ToArray());
        Assert.Empty(lost3);

        // Forged (Guid.Empty, Guid.Empty) row must NEVER be touched by internal padding rows.
        var emptySnap = await ReadDeliveryAsync(Guid.Empty);
        Assert.NotNull(emptySnap);
        Assert.Equal(OutboxDeliveryStatus.Leased, emptySnap.Status);

        // Chunk boundary (> 500 items per round-trip).
        var lost502 = await batchStore.MarkPublishedBatch(
            claimed.Skip(3).Select(c => new OutboxLeaseRef(c.DeliveryId, c.LeaseToken)).ToArray());
        Assert.Empty(lost502);

        foreach (var item in claimed)
        {
            var snap = await ReadDeliveryAsync(item.DeliveryId);
            Assert.NotNull(snap);
            Assert.Equal(OutboxDeliveryStatus.Published, snap.Status);
        }
    }
}
