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

        var (sampleAssemblyPath, defaultSku, initialStock, orderQuantity, exitCode) =
            await InvokeSampleAsync(["--in-memory", $"--ConnectionStrings:Sql={db.ConnectionString}"]);
        Assert.NotEmpty(sampleAssemblyPath);
        Assert.Equal(0, exitCode);

        var expectedRemainingStock = initialStock - orderQuantity;

        // Verify Orders module persisted the order.
        Assert.Equal(
            1,
            await db.QueryScalarAsync<int>(
                $"SELECT COUNT(*) FROM [orders].[Orders] WHERE Sku = N'{defaultSku}' AND Quantity = {orderQuantity};"));

        // Verify Inventory module decremented stock from InitialStockQuantity -> InitialStockQuantity - OrderQuantity via Inbox.
        Assert.Equal(
            expectedRemainingStock,
            await db.QueryScalarAsync<int>(
                $"SELECT AvailableQuantity FROM [inventory].[StockItems] WHERE Sku = N'{defaultSku}';"));

        // Verify shared [messaging] schema was migrated explicitly and Outbox/Inbox completed.
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
        Assert.Equal(1, await db.QueryScalarAsync<int>($"SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Status = {(byte)OutboxDeliveryStatus.Published} AND TransportName = N'in-memory';"));
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages] WHERE ConsumerName = N'inventory.order-created' AND TransportName = N'in-memory';"));
    }

    [Fact]
    public async Task Sample_InMemoryMode_RerunsMultipleTimesOnSameDb_Succeeds()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: false);

        const int runs = 4; // Crosses InitialStockQuantity (10) / OrderQuantity (3) boundary on run 4.
        string defaultSku = string.Empty;
        int initialStock = 0;
        int orderQuantity = 0;

        for (var i = 0; i < runs; i++)
        {
            var (_, sku, initQty, orderQty, exitCode) =
                await InvokeSampleAsync(["--in-memory", $"--ConnectionStrings:Sql={db.ConnectionString}"]);
            Assert.Equal(0, exitCode);
            defaultSku = sku;
            initialStock = initQty;
            orderQuantity = orderQty;
        }

        Assert.Equal(runs, await db.QueryScalarAsync<int>($"SELECT COUNT(*) FROM [orders].[Orders] WHERE Sku = N'{defaultSku}';"));
        Assert.Equal(runs, await db.QueryScalarAsync<int>($"SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Status = {(byte)OutboxDeliveryStatus.Published};"));
        Assert.Equal(runs, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages] WHERE ConsumerName = N'inventory.order-created';"));

        // Compute expected stock by simulating the same replenishment rule: reset to initialStock whenever stock < orderQuantity.
        var expectedStock = initialStock;
        for (var i = 0; i < runs; i++)
        {
            if (expectedStock < orderQuantity)
            {
                expectedStock = initialStock;
            }

            expectedStock -= orderQuantity;
        }

        Assert.Equal(
            expectedStock,
            await db.QueryScalarAsync<int>($"SELECT AvailableQuantity FROM [inventory].[StockItems] WHERE Sku = N'{defaultSku}';"));
    }

    [Fact]
    public async Task Sample_HelpFlag_PrintsUsageAndReturnsZero()
    {
        var (_, _, _, _, exitCode) = await InvokeSampleAsync(["--help"]);
        Assert.Equal(0, exitCode);
    }

    private static async Task<(string AssemblyPath, string DefaultSku, int InitialStock, int OrderQuantity, int ExitCode)> InvokeSampleAsync(string[] args)
    {
        var (repoRoot, sampleAssemblyPath) = ResolveSampleAssemblyPath();
        Assert.True(File.Exists(sampleAssemblyPath), $"Built sample assembly not found at '{sampleAssemblyPath}'. Run 'dotnet build Aster.slnx -c Release' first.");
        AssertSampleAssemblyIsUpToDate(repoRoot, sampleAssemblyPath);

        var alc = new SampleAssemblyLoadContext(sampleAssemblyPath);
        try
        {
            var sampleAssembly = alc.LoadFromAssemblyPath(sampleAssemblyPath);
            var sampleAppType = sampleAssembly.GetType("ModularMonolith.Sample.SampleApp", throwOnError: true)!;
            var runAsync = sampleAppType.GetMethod("RunAsync", BindingFlags.Public | BindingFlags.Static);
            Assert.NotNull(runAsync);

            var defaultSku = (string)sampleAppType.GetField("DefaultSku", BindingFlags.Public | BindingFlags.Static)!.GetRawConstantValue()!;
            var initialStock = (int)sampleAppType.GetField("InitialStockQuantity", BindingFlags.Public | BindingFlags.Static)!.GetRawConstantValue()!;
            var orderQuantity = (int)sampleAppType.GetField("OrderQuantity", BindingFlags.Public | BindingFlags.Static)!.GetRawConstantValue()!;

            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));
            var task = (Task<int>)runAsync.Invoke(null, [args, cts.Token])!;
            var exitCode = await task;
            return (sampleAssemblyPath, defaultSku, initialStock, orderQuantity, exitCode);
        }
        finally
        {
            alc.Unload();
        }
    }

    private static void AssertSampleAssemblyIsUpToDate(string repoRoot, string sampleAssemblyPath)
    {
        var sampleDir = Path.Combine(repoRoot, "samples", "ModularMonolith.Sample");
        var dllTimestamp = File.GetLastWriteTimeUtc(sampleAssemblyPath);

        string? newestSource = null;
        var newestSourceTimestamp = DateTime.MinValue;

        foreach (var file in Directory.EnumerateFiles(sampleDir, "*.*", SearchOption.AllDirectories))
        {
            var relative = Path.GetRelativePath(sampleDir, file);
            if (relative.StartsWith("bin" + Path.DirectorySeparatorChar, StringComparison.OrdinalIgnoreCase)
                || relative.StartsWith("obj" + Path.DirectorySeparatorChar, StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            if (!file.EndsWith(".cs", StringComparison.OrdinalIgnoreCase)
                && !file.EndsWith(".csproj", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            var writeUtc = File.GetLastWriteTimeUtc(file);
            if (writeUtc > newestSourceTimestamp)
            {
                newestSourceTimestamp = writeUtc;
                newestSource = relative;
            }
        }

        Assert.True(
            dllTimestamp >= newestSourceTimestamp,
            $"Built sample assembly '{sampleAssemblyPath}' ({dllTimestamp:O}) is older than source '{newestSource}' ({newestSourceTimestamp:O}). Rebuild the solution first: dotnet build Aster.slnx -c Release");
    }

    private static (string RepoRoot, string AssemblyPath) ResolveSampleAssemblyPath()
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
            return (dir.FullName, preferred);
        }

        return (dir.FullName, Path.Combine(dir.FullName, "samples", "ModularMonolith.Sample", "bin", fallbackConfig, "net10.0", "ModularMonolith.Sample.dll"));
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
