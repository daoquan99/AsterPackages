using Aster.Messaging.Persistence.EntityFrameworkCore;

namespace Aster.Messaging.Persistence.EFCore.Tests;

public sealed class CleanupSqlInvariantUnitTests
{
    [Fact]
    public void DeletePublishedSql_UsesNocountCandidateRecheck_WithoutTableHintsOrCreatedAtCutoff()
    {
        var store = new SqlServer.SqlServerMessagingCleanupStore("Server=.;Database=aster_unit_only;Trusted_Connection=True;", "messaging");
        var sql = store.DeletePublishedSql;

        var nocountOnIndex = sql.IndexOf("SET NOCOUNT ON;", StringComparison.Ordinal);
        var insertIndex = sql.IndexOf("INSERT @candidates (Id)", StringComparison.Ordinal);
        var nocountOffIndex = sql.IndexOf("SET NOCOUNT OFF;", StringComparison.Ordinal);
        var deleteIndex = sql.IndexOf("DELETE m", StringComparison.Ordinal);
        var recheckIndex = sql.IndexOf("WHERE NOT EXISTS", deleteIndex, StringComparison.Ordinal);

        Assert.True(nocountOnIndex >= 0);
        Assert.True(insertIndex > nocountOnIndex);
        Assert.True(nocountOffIndex > insertIndex);
        Assert.True(deleteIndex > nocountOffIndex);
        Assert.True(recheckIndex > deleteIndex);

        Assert.DoesNotContain("HOLDLOCK", sql, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("FORCESEEK", sql, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("NO_PERFORMANCE_SPOOL", sql, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("m.CreatedAtUtc < @cutoff", sql, StringComparison.OrdinalIgnoreCase); // Intentionally absent: CreatedAtUtc uses app clock vs DB clock, and age=0 is allowed.
    }

    [Fact]
    public async Task MessagingCleanupService_ShortRetention_BlockedByDefault_AllowedOnlyWithInternalOverride()
    {
        var store = new StubCleanupStore();

        var defaultRejected = new MessagingCleanupService(
            Microsoft.Extensions.Options.Options.Create(new MessagingCleanupOptions
            {
                Enabled = true,
                Interval = TimeSpan.FromSeconds(20),
                PublishedOutboxRetention = TimeSpan.FromMinutes(3),
                ProcessedInboxRetention = TimeSpan.FromMinutes(3),
            }),
            store);

        await Assert.ThrowsAsync<MessagingConfigurationException>(() => defaultRejected.StartAsync(CancellationToken.None));

        var zeroStillRejected = new MessagingCleanupService(
            Microsoft.Extensions.Options.Options.Create(new MessagingCleanupOptions
            {
                Enabled = true,
                Interval = TimeSpan.FromSeconds(20),
                PublishedOutboxRetention = TimeSpan.Zero,
                ProcessedInboxRetention = TimeSpan.FromMinutes(3),
                AllowShortRetentionForTesting = true,
            }),
            store);

        await Assert.ThrowsAsync<MessagingConfigurationException>(() => zeroStillRejected.StartAsync(CancellationToken.None));

        using var shortAllowed = new MessagingCleanupService(
            Microsoft.Extensions.Options.Options.Create(new MessagingCleanupOptions
            {
                Enabled = true,
                Interval = TimeSpan.FromSeconds(20),
                PublishedOutboxRetention = TimeSpan.FromMinutes(3),
                ProcessedInboxRetention = TimeSpan.FromMinutes(3),
                ReplayHorizon = TimeSpan.Zero,
                AllowShortRetentionForTesting = true,
            }),
            store);

        await shortAllowed.StartAsync(CancellationToken.None);
        await shortAllowed.StopAsync(CancellationToken.None);
    }

    private sealed class StubCleanupStore : IMessagingCleanupStore
    {
        public Task<int> DeletePublishedOlderThan(TimeSpan age, int batchSize, CancellationToken cancellationToken = default) => Task.FromResult(0);
        public Task<int> DeleteProcessedInboxOlderThan(TimeSpan age, int batchSize, CancellationToken cancellationToken = default) => Task.FromResult(0);
    }
}
