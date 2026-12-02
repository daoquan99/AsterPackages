using Aster.Messaging.Persistence;

namespace Aster.Messaging.Persistence.ConformanceTests;

/// <summary>
/// Abstract provider conformance contract for <see cref="IOutboxAdmin"/> (tech-design-p10 §5.6).
/// </summary>
public abstract class OutboxAdminConformanceTests
{
    protected abstract Task<IOutboxAdmin> CreateStoreAsync(CancellationToken cancellationToken = default);

    protected abstract Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default);

    protected abstract Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default);

    [Fact]
    public async Task Admin_Replay_OnlyDeadLettered()
    {
        var dlq1 = new OutboxSeed
        {
            MessageId = $"rep-dlq-1-{Guid.NewGuid():N}",
            Status = OutboxDeliveryStatus.DeadLettered,
            AttemptCount = 10,
            DeadLetteredAtUtc = DateTime.UtcNow.AddMinutes(-2),
            LastError = "Timeout",
        };
        var dlq2 = new OutboxSeed
        {
            MessageId = $"rep-dlq-2-{Guid.NewGuid():N}",
            Status = OutboxDeliveryStatus.DeadLettered,
            AttemptCount = 8,
            DeadLetteredAtUtc = DateTime.UtcNow.AddMinutes(-1),
            LastError = "Error2",
        };
        var pending = new OutboxSeed
        {
            MessageId = $"rep-pend-{Guid.NewGuid():N}",
            Status = OutboxDeliveryStatus.Pending,
            AttemptCount = 2,
        };
        var leased = new OutboxSeed
        {
            MessageId = $"rep-leased-{Guid.NewGuid():N}",
            Status = OutboxDeliveryStatus.Leased,
            AttemptCount = 1,
            LeaseToken = Guid.NewGuid(),
            LeaseUntilUtc = DateTime.UtcNow.AddMinutes(5),
        };
        var published = new OutboxSeed
        {
            MessageId = $"rep-pub-{Guid.NewGuid():N}",
            Status = OutboxDeliveryStatus.Published,
            AttemptCount = 1,
            PublishedAtUtc = DateTime.UtcNow.AddMinutes(-1),
        };

        await SeedAsync([dlq1, dlq2, pending, leased, published]);

        var admin = await CreateStoreAsync();
        await Assert.ThrowsAsync<ArgumentNullException>(() => admin.Replay(null!));
        Assert.Equal(0, await admin.Replay([]));

        var replayed = await admin.Replay([dlq1.DeliveryId, pending.DeliveryId, leased.DeliveryId, published.DeliveryId, Guid.NewGuid()]);
        Assert.Equal(1, replayed);

        var snap1 = await ReadDeliveryAsync(dlq1.DeliveryId);
        Assert.NotNull(snap1);
        Assert.Equal(OutboxDeliveryStatus.Pending, snap1.Status);
        Assert.Equal(0, snap1.AttemptCount);
        Assert.Null(snap1.DeadLetteredAtUtc);
        Assert.Null(snap1.LastError);

        Assert.Equal(0, await admin.Replay([dlq1.DeliveryId]));

        var snap2 = await ReadDeliveryAsync(dlq2.DeliveryId);
        Assert.NotNull(snap2);
        Assert.Equal(OutboxDeliveryStatus.DeadLettered, snap2.Status);
    }

    [Fact]
    public async Task CancelScheduled_OnlyAllPending()
    {
        var sharedAllPendingMsgId = Guid.NewGuid();
        var cancelMsgKey = $"cancel-all-pend-{Guid.NewGuid():N}";
        var allPending1 = new OutboxSeed
        {
            OutboxMessageId = sharedAllPendingMsgId,
            MessageId = cancelMsgKey,
            TransportName = "t1",
            Status = OutboxDeliveryStatus.Pending,
            NextAttemptAtUtc = DateTime.UtcNow.AddHours(1),
        };
        var allPending2 = new OutboxSeed
        {
            OutboxMessageId = sharedAllPendingMsgId,
            MessageId = cancelMsgKey,
            TransportName = "t2",
            Status = OutboxDeliveryStatus.Pending,
            NextAttemptAtUtc = DateTime.UtcNow.AddHours(1),
        };

        var leasedOnly = new OutboxSeed
        {
            MessageId = $"cancel-leased-{Guid.NewGuid():N}",
            Status = OutboxDeliveryStatus.Leased,
            AttemptCount = 1,
            LeaseToken = Guid.NewGuid(),
            LeaseUntilUtc = DateTime.UtcNow.AddMinutes(5),
        };

        var mixedMsgId = Guid.NewGuid();
        var mixedMsgKey = $"cancel-mixed-{Guid.NewGuid():N}";
        var mixedPending = new OutboxSeed
        {
            OutboxMessageId = mixedMsgId,
            MessageId = mixedMsgKey,
            TransportName = "t1",
            Status = OutboxDeliveryStatus.Pending,
            NextAttemptAtUtc = DateTime.UtcNow.AddHours(1),
        };
        var mixedLeased = new OutboxSeed
        {
            OutboxMessageId = mixedMsgId,
            MessageId = mixedMsgKey,
            TransportName = "t2",
            Status = OutboxDeliveryStatus.Leased,
            AttemptCount = 1,
            LeaseToken = Guid.NewGuid(),
            LeaseUntilUtc = DateTime.UtcNow.AddMinutes(5),
        };

        await SeedAsync([allPending1, allPending2, leasedOnly, mixedPending, mixedLeased]);

        var admin = await CreateStoreAsync();
        Assert.True(await admin.CancelScheduled(cancelMsgKey));
        Assert.False(await admin.CancelScheduled(cancelMsgKey));
        Assert.False(await admin.CancelScheduled($"missing-{Guid.NewGuid():N}"));

        Assert.Null(await ReadDeliveryAsync(allPending1.DeliveryId));
        Assert.Null(await ReadDeliveryAsync(allPending2.DeliveryId));

        Assert.False(await admin.CancelScheduled(leasedOnly.MessageId));
        Assert.False(await admin.CancelScheduled(mixedMsgKey));
        Assert.NotNull(await ReadDeliveryAsync(leasedOnly.DeliveryId));
        Assert.NotNull(await ReadDeliveryAsync(mixedPending.DeliveryId));
        Assert.NotNull(await ReadDeliveryAsync(mixedLeased.DeliveryId));
    }

    [Fact]
    public async Task Statistics_Counts()
    {
        var now = DateTime.UtcNow;
        await SeedAsync(
        [
            new OutboxSeed { MessageId = $"st-due-1-{Guid.NewGuid():N}", Status = OutboxDeliveryStatus.Pending, NextAttemptAtUtc = now.AddSeconds(-120) },
            new OutboxSeed { MessageId = $"st-due-2-{Guid.NewGuid():N}", Status = OutboxDeliveryStatus.Pending, NextAttemptAtUtc = now.AddSeconds(-30) },
            new OutboxSeed { MessageId = $"st-fut-1-{Guid.NewGuid():N}", Status = OutboxDeliveryStatus.Pending, NextAttemptAtUtc = now.AddHours(6) },
            new OutboxSeed { MessageId = $"st-lease-1-{Guid.NewGuid():N}", Status = OutboxDeliveryStatus.Leased, LeaseToken = Guid.NewGuid(), LeaseUntilUtc = now.AddMinutes(5), NextAttemptAtUtc = now.AddMinutes(5) },
            new OutboxSeed { MessageId = $"st-dlq-1-{Guid.NewGuid():N}", Status = OutboxDeliveryStatus.DeadLettered, DeadLetteredAtUtc = now.AddSeconds(-10) },
            new OutboxSeed { MessageId = $"st-dlq-2-{Guid.NewGuid():N}", Status = OutboxDeliveryStatus.DeadLettered, DeadLetteredAtUtc = now.AddSeconds(-5) },
            new OutboxSeed { MessageId = $"st-pub-1-{Guid.NewGuid():N}", Status = OutboxDeliveryStatus.Published, PublishedAtUtc = now.AddSeconds(-10) },
        ]);

        var admin = await CreateStoreAsync();
        var stats = await admin.GetStatistics();

        Assert.Equal(3, stats.Pending);
        Assert.Equal(1, stats.Leased);
        Assert.Equal(2, stats.DeadLettered);
        Assert.NotNull(stats.OldestPendingAge);
        Assert.InRange(stats.OldestPendingAge!.Value, TimeSpan.FromSeconds(100), TimeSpan.FromSeconds(240));
    }
}
