#if NET10_0_OR_GREATER
using System.Data;
using System.Reflection;
using System.Runtime.Loader;
using Aster.Messaging.Persistence;
using Microsoft.Data.SqlClient;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

[Collection(SqlServerTestGroup.Name)]
public sealed class SagaSampleReplayTests(SqlServerContainerFixture fixture)
{
    private const string Sentinel = "ASTER-SECRET-SENTINEL";

    [Fact]
    public async Task Sample_OutboxReplayCommand_InMemoryMode()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var deadDeliveryId = Guid.NewGuid();
        await SeedDeadLetteredOutboxAsync(db.ConnectionString, deadDeliveryId, "sample-dlq-msg-1", "in-memory");

        var (listExit, listOut, listErr) = await InvokeSampleAsync([
            "--in-memory",
            "--outbox-dead-letters",
            $"--ConnectionStrings:Sql={db.ConnectionString}",
        ]);

        Assert.Equal(0, listExit);
        Assert.Equal(string.Empty, listErr);
        Assert.Contains(deadDeliveryId.ToString(), listOut, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("sample-dlq-msg-1", listOut, StringComparison.Ordinal);
        Assert.DoesNotContain(Sentinel, listOut, StringComparison.Ordinal);
        Assert.DoesNotContain("AsterTest!Passw0rd2026", listOut, StringComparison.Ordinal);

        var (replayExit, replayOut, replayErr) = await InvokeSampleAsync([
            "--in-memory",
            "--outbox-replay",
            deadDeliveryId.ToString(),
            $"--ConnectionStrings:Sql={db.ConnectionString}",
        ]);

        Assert.Equal(0, replayExit);
        Assert.Equal(string.Empty, replayErr);
        Assert.Contains("1", replayOut, StringComparison.Ordinal);

        Assert.Equal((byte)OutboxDeliveryStatus.Pending, await db.QueryScalarAsync<byte>($"SELECT Status FROM [messaging].[OutboxDeliveries] WHERE Id = '{deadDeliveryId}';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>($"SELECT AttemptCount FROM [messaging].[OutboxDeliveries] WHERE Id = '{deadDeliveryId}';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>($"SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Id = '{deadDeliveryId}' AND DeadLetteredAtUtc IS NOT NULL;"));
        Assert.Equal(0, await db.QueryScalarAsync<int>($"SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Id = '{deadDeliveryId}' AND LastError IS NOT NULL;"));
        // Replay CLI must not create sample orders.
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'orders' AND TABLE_NAME = 'Orders';"));
    }

    [Fact]
    public async Task Sample_SqlPath_ReplayCommands()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var deadDeliveryId = Guid.NewGuid();
        await SeedDeadLetteredOutboxAsync(db.ConnectionString, deadDeliveryId, "sql-replay-msg-1", "in-memory");

        // 1. Outbox admin commands work on SQL path alone (without --in-memory and without --RabbitMQ:Uri).
        var (listExit, listOut, _) = await InvokeSampleAsync([
            "--outbox-dead-letters",
            $"--ConnectionStrings:Sql={db.ConnectionString}",
        ]);
        Assert.Equal(0, listExit);
        Assert.Contains(deadDeliveryId.ToString(), listOut, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain(Sentinel, listOut, StringComparison.Ordinal);

        var (replayExit, _, _) = await InvokeSampleAsync([
            "--outbox-replay",
            deadDeliveryId.ToString(),
            $"--ConnectionStrings:Sql={db.ConnectionString}",
        ]);
        Assert.Equal(0, replayExit);
        Assert.Equal((byte)OutboxDeliveryStatus.Pending, await db.QueryScalarAsync<byte>($"SELECT Status FROM [messaging].[OutboxDeliveries] WHERE Id = '{deadDeliveryId}';"));

        // 2. --dlq-requeue <endpoint> <n> with --in-memory exercises IDeadLetterAdmin.Requeue cleanly.
        var (dlqExit, dlqOut, dlqErr) = await InvokeSampleAsync([
            "--in-memory",
            "--dlq-requeue",
            "inventory.order-created",
            "5",
            $"--ConnectionStrings:Sql={db.ConnectionString}",
        ]);
        Assert.Equal(0, dlqExit);
        Assert.Equal(string.Empty, dlqErr);
        Assert.Contains("inventory.order-created", dlqOut, StringComparison.Ordinal);

        // 3. Invalid CLI arguments return non-zero without leaking secrets.
        var (badGuidExit, _, badGuidErr) = await InvokeSampleAsync([
            "--outbox-replay",
            "not-a-guid",
            $"--ConnectionStrings:Sql={db.ConnectionString}",
        ]);
        Assert.NotEqual(0, badGuidExit);
        Assert.DoesNotContain("AsterTest!Passw0rd2026", badGuidErr, StringComparison.Ordinal);
    }

    private static async Task SeedDeadLetteredOutboxAsync(
        string connectionString,
        Guid deliveryId,
        string messageId,
        string transportName)
    {
        var outboxMessageId = Guid.NewGuid();
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO [messaging].[OutboxMessages]
                (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc, TenantId)
            VALUES
                (@msgRowId, @messageId, N'orders.order-created', 1, N'application/json', @payload, N'{}', SYSUTCDATETIME(), @tenant);

            INSERT INTO [messaging].[OutboxDeliveries]
                (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, DeadLetteredAtUtc, LastError)
            VALUES
                (@deliveryId, @msgRowId, @transport, N'publish:orders.order-created/v1', 3, 5, SYSUTCDATETIME(), N'Aster.Messaging.MessagingException');
            """;
        cmd.Parameters.Add("@msgRowId", SqlDbType.UniqueIdentifier).Value = outboxMessageId;
        cmd.Parameters.Add("@messageId", SqlDbType.NVarChar, 128).Value = messageId;
        cmd.Parameters.Add("@payload", SqlDbType.NVarChar).Value = $"{{\"secret\":\"{Sentinel}\"}}";
        cmd.Parameters.Add("@tenant", SqlDbType.NVarChar, 128).Value = Sentinel;
        cmd.Parameters.Add("@deliveryId", SqlDbType.UniqueIdentifier).Value = deliveryId;
        cmd.Parameters.Add("@transport", SqlDbType.NVarChar, 128).Value = transportName;
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<(int ExitCode, string StdOut, string StdErr)> InvokeSampleAsync(string[] args)
    {
        var (repoRoot, sampleAssemblyPath) = ResolveSampleAssemblyPath();
        Assert.True(File.Exists(sampleAssemblyPath), $"Built sample assembly not found at '{sampleAssemblyPath}'. Run 'dotnet build Aster.slnx -c Release' first.");
        AssertSampleAssemblyIsUpToDate(repoRoot, sampleAssemblyPath);

        var originalOut = Console.Out;
        var originalErr = Console.Error;
        using var outWriter = new StringWriter();
        using var errWriter = new StringWriter();

        var alc = new SampleAssemblyLoadContext(sampleAssemblyPath);
        try
        {
            Console.SetOut(outWriter);
            Console.SetError(errWriter);

            var sampleAssembly = alc.LoadFromAssemblyPath(sampleAssemblyPath);
            var sampleAppType = sampleAssembly.GetType("ModularMonolith.Sample.SampleApp", throwOnError: true)!;
            var runAsync = sampleAppType.GetMethod("RunAsync", BindingFlags.Public | BindingFlags.Static);
            Assert.NotNull(runAsync);

            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));
            var task = (Task<int>)runAsync.Invoke(null, [args, cts.Token])!;
            var exitCode = await task;
            return (exitCode, outWriter.ToString(), errWriter.ToString());
        }
        finally
        {
            Console.SetOut(originalOut);
            Console.SetError(originalErr);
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
