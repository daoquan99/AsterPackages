using Aster.Messaging.Persistence;

namespace Aster.Messaging.Persistence.ConformanceTests;

/// <summary>
/// Abstract provider conformance contract for <see cref="IMessagingCleanupStore"/> and <see cref="ISagaCleanupStore"/> (tech-design-p10 §5.6).
/// </summary>
public abstract class CleanupStoreConformanceTests
{
    protected abstract Task<(IMessagingCleanupStore OutboxInboxCleanup, ISagaCleanupStore? SagaCleanup)> CreateStoreAsync(
        CancellationToken cancellationToken = default);

    protected abstract Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default);

    protected abstract Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default);

    [Fact]
    public async Task Cleanup_NeverDeletesPendingLeasedDeadLettered()
    {
        var now = DateTime.UtcNow;
        var oldPublished = new OutboxSeed
        {
            MessageId = $"cl-old-pub-{Guid.NewGuid():N}",
            Status = OutboxDeliveryStatus.Published,
            CreatedAtUtc = now.AddHours(-48),
            PublishedAtUtc = now.AddHours(-48),
        };
        var recentPublished = new OutboxSeed
        {
            MessageId = $"cl-rec-pub-{Guid.NewGuid():N}",
            Status = OutboxDeliveryStatus.Published,
            CreatedAtUtc = now.AddMinutes(-10),
            PublishedAtUtc = now.AddMinutes(-10),
        };
        var oldPending = new OutboxSeed
        {
            MessageId = $"cl-old-pend-{Guid.NewGuid():N}",
            Status = OutboxDeliveryStatus.Pending,
            CreatedAtUtc = now.AddHours(-48),
        };
        var oldLeased = new OutboxSeed
        {
            MessageId = $"cl-old-lease-{Guid.NewGuid():N}",
            Status = OutboxDeliveryStatus.Leased,
            CreatedAtUtc = now.AddHours(-48),
            LeaseToken = Guid.NewGuid(),
            LeaseUntilUtc = now.AddMinutes(5),
        };
        var oldDlq = new OutboxSeed
        {
            MessageId = $"cl-old-dlq-{Guid.NewGuid():N}",
            Status = OutboxDeliveryStatus.DeadLettered,
            CreatedAtUtc = now.AddHours(-48),
            DeadLetteredAtUtc = now.AddHours(-48),
        };

        var mixedMsgId = Guid.NewGuid();
        var mixedKey = $"cl-mixed-{Guid.NewGuid():N}";
        var mixedPub = new OutboxSeed
        {
            OutboxMessageId = mixedMsgId,
            MessageId = mixedKey,
            TransportName = "t1",
            Status = OutboxDeliveryStatus.Published,
            CreatedAtUtc = now.AddHours(-48),
            PublishedAtUtc = now.AddHours(-48),
        };
        var mixedPending = new OutboxSeed
        {
            OutboxMessageId = mixedMsgId,
            MessageId = mixedKey,
            TransportName = "t2",
            Status = OutboxDeliveryStatus.Pending,
            CreatedAtUtc = now.AddHours(-48),
        };

        await SeedAsync([oldPublished, recentPublished, oldPending, oldLeased, oldDlq, mixedPub, mixedPending]);

        var (cleanup, _) = await CreateStoreAsync();
        var deleted = await cleanup.DeletePublishedOlderThan(TimeSpan.FromHours(1), batchSize: 100);

        Assert.Equal(1, deleted);
        Assert.Null(await ReadDeliveryAsync(oldPublished.DeliveryId));
        Assert.NotNull(await ReadDeliveryAsync(recentPublished.DeliveryId));
        Assert.NotNull(await ReadDeliveryAsync(oldPending.DeliveryId));
        Assert.NotNull(await ReadDeliveryAsync(oldLeased.DeliveryId));
        Assert.NotNull(await ReadDeliveryAsync(oldDlq.DeliveryId));
        Assert.NotNull(await ReadDeliveryAsync(mixedPub.DeliveryId));
        Assert.NotNull(await ReadDeliveryAsync(mixedPending.DeliveryId));
    }
}
