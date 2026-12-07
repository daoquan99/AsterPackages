using System.Reflection;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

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
            }),
            store,
            shortRetentionOverride: new MessagingCleanupShortRetentionOverride { AllowShortRetention = true });

        await Assert.ThrowsAsync<MessagingConfigurationException>(() => zeroStillRejected.StartAsync(CancellationToken.None));

        using var shortAllowed = new MessagingCleanupService(
            Microsoft.Extensions.Options.Options.Create(new MessagingCleanupOptions
            {
                Enabled = true,
                Interval = TimeSpan.FromSeconds(20),
                PublishedOutboxRetention = TimeSpan.FromMinutes(3),
                ProcessedInboxRetention = TimeSpan.FromMinutes(3),
                ReplayHorizon = TimeSpan.Zero,
            }),
            store,
            shortRetentionOverride: new MessagingCleanupShortRetentionOverride { AllowShortRetention = true });

        await shortAllowed.StartAsync(CancellationToken.None);
        await shortAllowed.StopAsync(CancellationToken.None);

        // Verify DI registration works with and without the internal override marker.
        var servicesWithoutOverride = new ServiceCollection();
        servicesWithoutOverride.AddSingleton<IMessagingCleanupStore>(store);
        servicesWithoutOverride.AddAsterMessagingCleanup(o =>
        {
            o.Enabled = true;
            o.Interval = TimeSpan.FromSeconds(20);
            o.PublishedOutboxRetention = TimeSpan.FromMinutes(3);
            o.ProcessedInboxRetention = TimeSpan.FromMinutes(3);
            o.ReplayHorizon = TimeSpan.Zero;
        });
        await using (var spNoOverride = servicesWithoutOverride.BuildServiceProvider())
        {
            var svc = spNoOverride.GetRequiredService<MessagingCleanupService>();
            await Assert.ThrowsAsync<MessagingConfigurationException>(() => svc.StartAsync(CancellationToken.None));
        }

        var servicesWithOverride = new ServiceCollection();
        servicesWithOverride.AddSingleton<IMessagingCleanupStore>(store);
        servicesWithOverride.AddSingleton(new MessagingCleanupShortRetentionOverride { AllowShortRetention = true });
        servicesWithOverride.AddAsterMessagingCleanup(o =>
        {
            o.Enabled = true;
            o.Interval = TimeSpan.FromSeconds(20);
            o.PublishedOutboxRetention = TimeSpan.FromMinutes(3);
            o.ProcessedInboxRetention = TimeSpan.FromMinutes(3);
            o.ReplayHorizon = TimeSpan.Zero;
        });
        await using (var spWithOverride = servicesWithOverride.BuildServiceProvider())
        {
            var svc = spWithOverride.GetRequiredService<MessagingCleanupService>();
            await svc.StartAsync(CancellationToken.None);
            await svc.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task MessagingCleanupOptions_BindNonPublicProperties_CannotBypassOneHourRetentionFloor()
    {
        var nonPublicProps = typeof(MessagingCleanupOptions)
            .GetProperties(BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.Empty(nonPublicProps);

        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Cleanup:Enabled"] = "true",
                ["Cleanup:Interval"] = "00:00:20",
                ["Cleanup:PublishedOutboxRetention"] = "00:03:00",
                ["Cleanup:ProcessedInboxRetention"] = "00:03:00",
                ["Cleanup:AllowShortRetentionForTesting"] = "true",
            })
            .Build();

        var boundOptions = new MessagingCleanupOptions();
        config.GetSection("Cleanup").Bind(boundOptions, o => o.BindNonPublicProperties = true);

        using var service = new MessagingCleanupService(
            Microsoft.Extensions.Options.Options.Create(boundOptions),
            new StubCleanupStore());

        await Assert.ThrowsAsync<MessagingConfigurationException>(() => service.StartAsync(CancellationToken.None));
    }

    private sealed class StubCleanupStore : IMessagingCleanupStore
    {
        public Task<int> DeletePublishedOlderThan(TimeSpan age, int batchSize, CancellationToken cancellationToken = default) => Task.FromResult(0);
        public Task<int> DeleteProcessedInboxOlderThan(TimeSpan age, int batchSize, CancellationToken cancellationToken = default) => Task.FromResult(0);
    }
}
