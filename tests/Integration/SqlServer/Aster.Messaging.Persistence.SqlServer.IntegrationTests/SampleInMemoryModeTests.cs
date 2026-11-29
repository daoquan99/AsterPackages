#if NET10_0_OR_GREATER
using System.Reflection;
using System.Runtime.Loader;
using Aster.Messaging.Persistence;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

[Collection(SqlServerTestGroup.Name)]
public sealed class SampleInMemoryModeTests(SqlServerContainerFixture fixture)
{
    [Fact]
    public async Task Sample_InMemoryMode_RunsEndToEnd()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: false);

        var sampleAssemblyPath = ResolveSampleAssemblyPath();
        Assert.True(File.Exists(sampleAssemblyPath), $"Built sample assembly not found at '{sampleAssemblyPath}'. Run 'dotnet build Aster.slnx' first.");

        var alc = new SampleAssemblyLoadContext(sampleAssemblyPath);
        try
        {
            var sampleAssembly = alc.LoadFromAssemblyPath(sampleAssemblyPath);
            var sampleAppType = sampleAssembly.GetType("ModularMonolith.Sample.SampleApp", throwOnError: true)!;
            var runAsync = sampleAppType.GetMethod("RunAsync", BindingFlags.Public | BindingFlags.Static);
            Assert.NotNull(runAsync);

            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));
            string[] args = ["--in-memory", $"--ConnectionStrings:Sql={db.ConnectionString}"];

            var task = (Task<int>)runAsync.Invoke(null, [args, cts.Token])!;
            var exitCode = await task;
            Assert.Equal(0, exitCode);
        }
        finally
        {
            alc.Unload();
        }

        // Verify Orders module persisted the order.
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[Orders] WHERE Sku = N'WIDGET-01' AND Quantity = 3;"));

        // Verify Inventory module decremented stock from 10 -> 7 via Inbox.
        Assert.Equal(7, await db.QueryScalarAsync<int>("SELECT AvailableQuantity FROM [inventory].[StockItems] WHERE Sku = N'WIDGET-01';"));

        // Verify shared [messaging] schema was migrated explicitly and Outbox/Inbox completed.
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
        Assert.Equal(1, await db.QueryScalarAsync<int>($"SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Status = {(byte)OutboxDeliveryStatus.Published} AND TransportName = N'in-memory';"));
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages] WHERE ConsumerName = N'inventory.order-created' AND TransportName = N'in-memory';"));
    }

    private static string ResolveSampleAssemblyPath()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "Aster.slnx")))
        {
            dir = dir.Parent;
        }

        if (dir is null)
        {
            throw new InvalidOperationException("Could not locate repository root containing Aster.slnx.");
        }

        var preferredConfig = AppContext.BaseDirectory.Contains($"{Path.DirectorySeparatorChar}Release{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase)
            ? "Release"
            : "Debug";
        var fallbackConfig = preferredConfig == "Release" ? "Debug" : "Release";

        var preferred = Path.Combine(dir.FullName, "samples", "ModularMonolith.Sample", "bin", preferredConfig, "net10.0", "ModularMonolith.Sample.dll");
        if (File.Exists(preferred))
        {
            return preferred;
        }

        return Path.Combine(dir.FullName, "samples", "ModularMonolith.Sample", "bin", fallbackConfig, "net10.0", "ModularMonolith.Sample.dll");
    }

    private sealed class SampleAssemblyLoadContext(string sampleAssemblyPath) : AssemblyLoadContext(isCollectible: true)
    {
        private readonly AssemblyDependencyResolver _resolver = new(sampleAssemblyPath);

        protected override Assembly? Load(AssemblyName assemblyName)
        {
            if (string.Equals(assemblyName.Name, "ModularMonolith.Sample", StringComparison.OrdinalIgnoreCase))
            {
                return null;
            }

            try
            {
                return Default.LoadFromAssemblyName(assemblyName);
            }
            catch (FileNotFoundException)
            {
            }

            var resolved = _resolver.ResolveAssemblyToPath(assemblyName);
            return resolved is not null ? LoadFromAssemblyPath(resolved) : null;
        }
    }
}
#endif
