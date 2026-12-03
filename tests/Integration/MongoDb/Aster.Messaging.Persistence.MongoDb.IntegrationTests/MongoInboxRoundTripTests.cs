using System.Collections.Concurrent;
using System.Text.Json;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.MongoDb;
using Aster.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using MongoDB.Bson;
using MongoDB.Driver;
using Xunit;
using Xunit.Abstractions;

namespace Aster.Messaging.Persistence.MongoDb.IntegrationTests;

[Collection("MongoDb")]
public sealed class MongoInboxRoundTripTests(MongoTestFixture fixture, ITestOutputHelper output)
{
    [Fact]
    public async Task Measure_Mongo_Inbox_WireCommands_PerMessage()
    {
        var (u1, d1) = await RunScenarioAsync(InboxDuplicateCheck.InsertFirst, writeBusinessDoc: true, "insert-biz");
        Assert.Equal(3, u1.Count);
        Assert.Equal(2, d1.Count);

        var (u2, d2) = await RunScenarioAsync(InboxDuplicateCheck.InsertFirst, writeBusinessDoc: false, "insert-nobiz");
        Assert.Equal(2, u2.Count);
        Assert.Equal(2, d2.Count);

        var (u3, d3) = await RunScenarioAsync(InboxDuplicateCheck.CheckFirst, writeBusinessDoc: true, "check-biz");
        Assert.Equal(4, u3.Count);
        Assert.Single(d3);
    }

    [Fact]
    public async Task Mongo_Inbox_ConcurrentDuplicates_OnlyOneProcessed()
    {
        var dbName = fixture.CreateDatabaseName("aster_conc_");
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureServices: s =>
            {
                s.AddAsterMongoInbox(o =>
                {
                    o.DuplicateCheck = InboxDuplicateCheck.InsertFirst;
                    o.Consumers.Add(typeof(ProbeConsumer));
                });
            },
            client: client,
            configureMessaging: m => m.AddMessageContract<ProbeMsg>());
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        try
        {
            var db = client.GetDatabase(dbName);
            var biz = db.GetCollection<BsonDocument>("conc_biz");
            var msgId = $"mongo-conc-{Guid.NewGuid():N}";
            var businessRuns = 0;

            async Task RunWithRetryAsync()
            {
                for (var attempt = 0; attempt < 5; attempt++)
                {
                    try
                    {
                        await InvokeAsync(sp, msgId, writeBusinessDoc: true, biz, () =>
                        {
                            Interlocked.Increment(ref businessRuns);
                            return Task.CompletedTask;
                        }, enqueueOutbox: true);
                        return;
                    }
                    catch (MongoException ex) when (ex.HasErrorLabel("TransientTransactionError"))
                    {
                    }
                }
            }

            await Task.WhenAll(RunWithRetryAsync(), RunWithRetryAsync());

            Assert.Equal(1, Volatile.Read(ref businessRuns));
            Assert.Equal(1, await db.GetCollection<BsonDocument>("aster_inbox").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty));
            Assert.Equal(1, await biz.CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty));
            Assert.Equal(1, await db.GetCollection<BsonDocument>("aster_outbox").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty));
        }
        finally
        {
            await MongoTestFixture.StopHostedServicesAsync(sp, CancellationToken.None);
            try { await client.DropDatabaseAsync(dbName, CancellationToken.None); } catch { }
        }
    }

    [Fact]
    public async Task Mongo_Inbox_ConsumerThrows_RollsBackInboxBusinessAndOutbox()
    {
        var dbName = fixture.CreateDatabaseName("aster_rb_");
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureServices: s =>
            {
                s.AddAsterMongoInbox(o => o.Consumers.Add(typeof(ProbeConsumer)));
            },
            client: client,
            configureMessaging: m => m.AddMessageContract<ProbeMsg>());
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        try
        {
            var db = client.GetDatabase(dbName);
            var biz = db.GetCollection<BsonDocument>("rb_biz");
            var msgId = $"mongo-rb-{Guid.NewGuid():N}";

            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                InvokeAsync(
                    sp,
                    msgId,
                    writeBusinessDoc: true,
                    biz,
                    () => throw new InvalidOperationException("Simulated Mongo consumer failure"),
                    enqueueOutbox: true));

            Assert.Equal(0, await db.GetCollection<BsonDocument>("aster_inbox").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty));
            Assert.Equal(0, await biz.CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty));
            Assert.Equal(0, await db.GetCollection<BsonDocument>("aster_outbox").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty));
        }
        finally
        {
            await MongoTestFixture.StopHostedServicesAsync(sp, CancellationToken.None);
            try { await client.DropDatabaseAsync(dbName, CancellationToken.None); } catch { }
        }
    }

    private async Task<(IReadOnlyList<string> Unique, IReadOnlyList<string> Duplicate)> RunScenarioAsync(
        InboxDuplicateCheck mode,
        bool writeBusinessDoc,
        string label)
    {
        var dbName = fixture.CreateDatabaseName("aster_rt_");
        using var client = fixture.CreateObservedClient(out var commands);
        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureServices: s =>
            {
                s.AddAsterMongoInbox(o =>
                {
                    o.DuplicateCheck = mode;
                    o.Consumers.Add(typeof(ProbeConsumer));
                });
            },
            client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        try
        {
            var db = client.GetDatabase(dbName);
            var biz = db.GetCollection<BsonDocument>("rt_biz");

            var msgId = $"mongo-rt-{label}-{Guid.NewGuid():N}";
            while (commands.TryDequeue(out _)) { }

            await InvokeAsync(sp, msgId, writeBusinessDoc, biz);
            var uniqueCmds = DrainCommands(commands);
            output.WriteLine($"[Mongo {label} - UNIQUE] Commands={uniqueCmds.Count}: {string.Join(" -> ", uniqueCmds)}");

            await InvokeAsync(sp, msgId, writeBusinessDoc, biz);
            var dupCmds = DrainCommands(commands);
            output.WriteLine($"[Mongo {label} - DUPLICATE] Commands={dupCmds.Count}: {string.Join(" -> ", dupCmds)}");

            return (uniqueCmds, dupCmds);
        }
        finally
        {
            await MongoTestFixture.StopHostedServicesAsync(sp, CancellationToken.None);
            try { await client.DropDatabaseAsync(dbName, CancellationToken.None); } catch { }
        }
    }

    private static async Task InvokeAsync(
        IServiceProvider root,
        string messageId,
        bool writeBusinessDoc,
        IMongoCollection<BsonDocument> biz,
        Func<Task>? afterWrite = null,
        bool enqueueOutbox = false)
    {
        using var scope = root.CreateScope();
        var mw = scope.ServiceProvider.GetRequiredService<MongoInboxConsumeMiddleware>();
        var env = new MessageEnvelope(
            MessageId: messageId,
            MessageType: "rt.probe",
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: DateTimeOffset.UtcNow,
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: JsonSerializer.SerializeToUtf8Bytes(new ProbeMsg(messageId)));

        var consumeCtx = new DefaultConsumeContext<ProbeMsg>(
            new ProbeMsg(messageId),
            env,
            scope.ServiceProvider.GetRequiredService<IPublishEndpoint>(),
            scope.ServiceProvider.GetRequiredService<ISendEndpointProvider>(),
            new DeliveryInfo(1, 0, 1),
            CancellationToken.None);

        var mwCtx = new ConsumeMiddlewareContext(consumeCtx, typeof(ProbeConsumer), "rt-ep", "inmemory", scope.ServiceProvider);

        await mw.Invoke(mwCtx, async () =>
        {
            var session = scope.ServiceProvider.GetRequiredService<IMongoConsumeSession>().Session;
            if (writeBusinessDoc)
            {
                await biz.InsertOneAsync(session, new BsonDocument("_id", Guid.NewGuid().ToString("N"))).ConfigureAwait(false);
            }

            if (enqueueOutbox)
            {
                var outbox = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
                await outbox.EnqueueAsync(session, new ProbeMsg(messageId)).ConfigureAwait(false);
            }

            if (afterWrite is not null)
            {
                await afterWrite().ConfigureAwait(false);
            }
        }).ConfigureAwait(false);
    }

    private static List<string> DrainCommands(ConcurrentQueue<BsonDocument> commands)
    {
        var list = new List<string>();
        while (commands.TryDequeue(out var doc))
        {
            var firstElem = doc.ElementAt(0);
            list.Add($"{firstElem.Name}={firstElem.Value}");
        }

        return list;
    }

    [AsterMessage("rt.probe", 1)]
    private sealed record ProbeMsg(string Id);

    private sealed class ProbeConsumer : IConsumer<ProbeMsg>
    {
        public Task Consume(ConsumeContext<ProbeMsg> context) => Task.CompletedTask;
    }
}
