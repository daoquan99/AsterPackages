using System.Collections.Concurrent;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.ConformanceTests;
using Microsoft.Extensions.DependencyInjection;
using MongoDB.Bson;
using MongoDB.Driver;
using Xunit;
using Xunit.Abstractions;

namespace Aster.Messaging.Persistence.MongoDb.IntegrationTests;

[Collection("MongoDb")]
public sealed class MongoClaimExplainTests(MongoTestFixture fixture, ITestOutputHelper output)
{
    private const int SeedCount = 20_000;
    private const int BatchSize = 100;

    [Fact]
    public async Task Claim_Step1Explain_20kDue_UsesClaimIndexWithoutSort_AndBoundedKeysExamined()
    {
        var dbName = fixture.CreateDatabaseName("aster_explain_due_");
        using var client = fixture.CreateObservedClient(out var commands);
        using var sp = fixture.BuildServiceProvider(dbName, client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        try
        {
            await SeedOutboxInChunksAsync(client, dbName, SeedCount, DateTimeOffset.UtcNow.AddMinutes(-5), "inmemory");

            while (commands.TryDequeue(out _)) { }

            var store = sp.GetRequiredService<IOutboxStore>();
            var claimed = await store.Claim(BatchSize, TimeSpan.FromMinutes(5), ["inmemory"], CancellationToken.None);
            Assert.Equal(BatchSize, claimed.Count);

            var step1Find = FindStep1Command(commands);
            var explain = await RunExplainAsync(client, dbName, step1Find);
            output.WriteLine("EXPLAIN (20k due): " + explain.ToJson());

            var stats = explain["executionStats"].AsBsonDocument;
            var totalKeysExamined = stats["totalKeysExamined"].ToInt64();
            var totalDocsExamined = stats["totalDocsExamined"].ToInt64();
            var nReturned = stats["nReturned"].ToInt64();
            var winningStages = CollectStages(explain["queryPlanner"]["winningPlan"]);
            var executionStages = CollectStages(explain["executionStats"]["executionStages"]);
            var indexNames = CollectIndexNames(explain["queryPlanner"]["winningPlan"]);

            output.WriteLine($"20k due -> nReturned={nReturned}, totalKeysExamined={totalKeysExamined}, totalDocsExamined={totalDocsExamined}, winningStages=[{string.Join(",", winningStages)}], execStages=[{string.Join(",", executionStages)}], indexes=[{string.Join(",", indexNames)}]");

            Assert.Equal(BatchSize, nReturned);
            Assert.DoesNotContain("SORT", winningStages, StringComparer.Ordinal);
            Assert.DoesNotContain("SORT", executionStages, StringComparer.Ordinal);
            Assert.DoesNotContain("COLLSCAN", winningStages, StringComparer.Ordinal);
            Assert.DoesNotContain("COLLSCAN", executionStages, StringComparer.Ordinal);
            Assert.Contains("ix_claim_v2", indexNames, StringComparer.Ordinal);
            Assert.True(totalKeysExamined <= 2 * BatchSize, $"Expected totalKeysExamined <= {2 * BatchSize}, actual {totalKeysExamined}.");
            Assert.True(totalDocsExamined <= 2 * BatchSize, $"Expected totalDocsExamined <= {2 * BatchSize}, actual {totalDocsExamined}.");
        }
        finally
        {
            await client.DropDatabaseAsync(dbName, CancellationToken.None);
        }
    }

    [Fact]
    public async Task Claim_Step1Explain_20kFutureAnd5Due_HasBoundedKeysExamined()
    {
        var dbName = fixture.CreateDatabaseName("aster_explain_fut_");
        using var client = fixture.CreateObservedClient(out var commands);
        using var sp = fixture.BuildServiceProvider(dbName, client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        try
        {
            const int dueCount = 5;
            await SeedOutboxInChunksAsync(client, dbName, SeedCount, DateTimeOffset.UtcNow.AddHours(1), "inmemory");
            await SeedOutboxInChunksAsync(client, dbName, dueCount, DateTimeOffset.UtcNow.AddSeconds(-5), "inmemory");

            while (commands.TryDequeue(out _)) { }

            var store = sp.GetRequiredService<IOutboxStore>();
            var claimed = await store.Claim(BatchSize, TimeSpan.FromMinutes(5), ["inmemory"], CancellationToken.None);
            Assert.Equal(dueCount, claimed.Count);

            var step1Find = FindStep1Command(commands);
            var explain = await RunExplainAsync(client, dbName, step1Find);
            output.WriteLine("EXPLAIN (20k future + 5 due): " + explain.ToJson());

            var stats = explain["executionStats"].AsBsonDocument;
            var totalKeysExamined = stats["totalKeysExamined"].ToInt64();
            var totalDocsExamined = stats["totalDocsExamined"].ToInt64();
            var nReturned = stats["nReturned"].ToInt64();
            var winningStages = CollectStages(explain["queryPlanner"]["winningPlan"]);
            var executionStages = CollectStages(explain["executionStats"]["executionStages"]);
            var indexNames = CollectIndexNames(explain["queryPlanner"]["winningPlan"]);

            output.WriteLine($"20k future + 5 due -> nReturned={nReturned}, totalKeysExamined={totalKeysExamined}, totalDocsExamined={totalDocsExamined}, winningStages=[{string.Join(",", winningStages)}], execStages=[{string.Join(",", executionStages)}], indexes=[{string.Join(",", indexNames)}]");

            Assert.DoesNotContain("SORT", winningStages, StringComparer.Ordinal);
            Assert.DoesNotContain("SORT", executionStages, StringComparer.Ordinal);
            Assert.DoesNotContain("COLLSCAN", winningStages, StringComparer.Ordinal);
            Assert.DoesNotContain("COLLSCAN", executionStages, StringComparer.Ordinal);
            Assert.Contains("ix_claim_v2", indexNames, StringComparer.Ordinal);
            Assert.True(totalKeysExamined <= 2 * BatchSize, $"Expected totalKeysExamined <= {2 * BatchSize} (bounded above by due cutoff), actual {totalKeysExamined}.");
        }
        finally
        {
            await client.DropDatabaseAsync(dbName, CancellationToken.None);
        }
    }

    [Fact]
    public async Task Claim_Step1Explain_BothLegacyAndV2IndexesPresent_UsesV2WithoutSort()
    {
        var dbName = fixture.CreateDatabaseName("aster_explain_both_");
        using var client = fixture.CreateObservedClient(out var commands);

        var outboxColl = client.GetDatabase(dbName).GetCollection<BsonDocument>("aster_outbox");
        await client.GetDatabase(dbName).CreateCollectionAsync("aster_outbox", cancellationToken: CancellationToken.None);
        await outboxColl.Indexes.CreateOneAsync(
            new CreateIndexModel<BsonDocument>(
                new BsonDocumentIndexKeysDefinition<BsonDocument>(new BsonDocument
                {
                    ["status"] = 1,
                    ["nextAttemptAtUtc"] = 1,
                    ["createdAtUtc"] = 1
                }),
                new CreateIndexOptions<BsonDocument>
                {
                    Name = "ix_claim",
                    PartialFilterExpression = new BsonDocument("status", new BsonDocument("$lt", 2))
                }),
            cancellationToken: CancellationToken.None);

        using var sp = fixture.BuildServiceProvider(dbName, client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        try
        {
            await SeedOutboxInChunksAsync(client, dbName, SeedCount, DateTimeOffset.UtcNow.AddMinutes(-5), "inmemory");

            while (commands.TryDequeue(out _)) { }

            var store = sp.GetRequiredService<IOutboxStore>();
            var claimed = await store.Claim(BatchSize, TimeSpan.FromMinutes(5), ["inmemory"], CancellationToken.None);
            Assert.Equal(BatchSize, claimed.Count);

            var step1Find = FindStep1Command(commands);
            var explain = await RunExplainAsync(client, dbName, step1Find);
            output.WriteLine("EXPLAIN (both ix_claim + ix_claim_v2): " + explain.ToJson());

            var stats = explain["executionStats"].AsBsonDocument;
            var totalKeysExamined = stats["totalKeysExamined"].ToInt64();
            var winningStages = CollectStages(explain["queryPlanner"]["winningPlan"]);
            var executionStages = CollectStages(explain["executionStats"]["executionStages"]);
            var indexNames = CollectIndexNames(explain["queryPlanner"]["winningPlan"]);

            Assert.DoesNotContain("SORT", winningStages, StringComparer.Ordinal);
            Assert.DoesNotContain("SORT", executionStages, StringComparer.Ordinal);
            Assert.DoesNotContain("COLLSCAN", winningStages, StringComparer.Ordinal);
            Assert.Contains("ix_claim_v2", indexNames, StringComparer.Ordinal);
            Assert.DoesNotContain("ix_claim", indexNames, StringComparer.Ordinal);
            Assert.True(totalKeysExamined <= 2 * BatchSize, $"Expected totalKeysExamined <= {2 * BatchSize}, actual {totalKeysExamined}.");
        }
        finally
        {
            await client.DropDatabaseAsync(dbName, CancellationToken.None);
        }
    }

    [Fact]
    public async Task Claim_MultiTransportBacklog_ClaimsRequestedTransportOnly()
    {
        var dbName = fixture.CreateDatabaseName("aster_explain_2tx_");
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(dbName, client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        try
        {
            var earlier = DateTimeOffset.UtcNow.AddMinutes(-10);
            var later = DateTimeOffset.UtcNow.AddMinutes(-2);
            await SeedOutboxInChunksAsync(client, dbName, 500, earlier, "kafka");
            await SeedOutboxInChunksAsync(client, dbName, 15, later, "inmemory");

            var store = sp.GetRequiredService<IOutboxStore>();
            var batch1 = await store.Claim(10, TimeSpan.FromMinutes(5), ["inmemory"], CancellationToken.None);
            var batch2 = await store.Claim(10, TimeSpan.FromMinutes(5), ["inmemory"], CancellationToken.None);

            Assert.Equal(10, batch1.Count);
            Assert.Equal(5, batch2.Count);
            Assert.All(batch1.Concat(batch2), d => Assert.Equal("inmemory", d.TransportName));
        }
        finally
        {
            await client.DropDatabaseAsync(dbName, CancellationToken.None);
        }
    }

    private static async Task SeedOutboxInChunksAsync(
        IMongoClient client,
        string dbName,
        int count,
        DateTimeOffset nextAttemptAtUtc,
        string transportName)
    {
        const int chunkSize = 2_000;
        var baseCreated = DateTimeOffset.UtcNow.AddMinutes(-1);

        for (var offset = 0; offset < count; offset += chunkSize)
        {
            var take = Math.Min(chunkSize, count - offset);
            var seeds = new List<OutboxSeed>(take);
            for (var i = 0; i < take; i++)
            {
                var seq = offset + i;
                seeds.Add(new OutboxSeed
                {
                    MessageId = $"exp-{seq}-{Guid.NewGuid():N}",
                    TransportName = transportName,
                    NextAttemptAtUtc = nextAttemptAtUtc.AddMilliseconds(seq).UtcDateTime,
                    CreatedAtUtc = baseCreated.AddMilliseconds(seq).UtcDateTime
                });
            }

            await MongoTestFixture.SeedOutboxAsync(client, dbName, "aster_", seeds, CancellationToken.None);
        }
    }

    private static BsonDocument FindStep1Command(ConcurrentQueue<BsonDocument> commands)
    {
        var cmd = commands.FirstOrDefault(c =>
            c.Contains("find") &&
            c["find"].AsString == "aster_outbox" &&
            c.TryGetValue("filter", out var f) &&
            f is BsonDocument fd &&
            fd.Contains("transportName"));

        Assert.NotNull(cmd);
        return cmd;
    }

    private static async Task<BsonDocument> RunExplainAsync(
        IMongoClient client,
        string dbName,
        BsonDocument capturedFindCommand)
    {
        var findCommand = new BsonDocument
        {
            ["find"] = capturedFindCommand["find"],
            ["filter"] = capturedFindCommand["filter"]
        };
        if (capturedFindCommand.TryGetValue("sort", out var sort))
        {
            findCommand["sort"] = sort;
        }

        if (capturedFindCommand.TryGetValue("projection", out var proj))
        {
            findCommand["projection"] = proj;
        }

        if (capturedFindCommand.TryGetValue("limit", out var limit))
        {
            findCommand["limit"] = limit;
        }

        var explainCommand = new BsonDocument
        {
            ["explain"] = findCommand,
            ["verbosity"] = "executionStats"
        };

        return await client.GetDatabase(dbName)
            .RunCommandAsync<BsonDocument>(explainCommand, cancellationToken: CancellationToken.None);
    }

    private static List<string> CollectStages(BsonValue planNode)
    {
        var stages = new List<string>();
        Walk(planNode, stages, "stage");
        return stages;
    }

    private static List<string> CollectIndexNames(BsonValue planNode)
    {
        var names = new List<string>();
        Walk(planNode, names, "indexName");
        return names;
    }

    private static void Walk(BsonValue value, List<string> sink, string targetKey)
    {
        if (value is BsonDocument d)
        {
            foreach (var elem in d)
            {
                if (string.Equals(elem.Name, targetKey, StringComparison.Ordinal) && elem.Value.IsString)
                {
                    sink.Add(elem.Value.AsString);
                }
                else
                {
                    Walk(elem.Value, sink, targetKey);
                }
            }
        }
        else if (value is BsonArray arr)
        {
            foreach (var item in arr)
            {
                Walk(item, sink, targetKey);
            }
        }
    }
}
