using System.Text;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Transport;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Persistence.EFCore.Tests;

public sealed class OutboxBatchEnqueueUnitTests
{
    [Fact]
    public async Task EnqueueBatchAsync_NullAndBoundsValidation_ThrowsAndStagesNothing()
    {
        var sp = BuildProvider();
        await using var provider = sp;
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<BatchTestDbContext>();
        var publisher = scope.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<BatchTestDbContext>>();

        await Assert.ThrowsAsync<ArgumentNullException>(() =>
            publisher.EnqueueBatchAsync<BatchOrderEvent>(null!));
        await Assert.ThrowsAsync<ArgumentNullException>(() =>
            publisher.EnqueueBatchAsync<BatchOrderEvent>(null!, [new BatchOrderEvent("a")]));
        await Assert.ThrowsAsync<ArgumentNullException>(() =>
            publisher.EnqueueBatchAsync<BatchOrderEvent>(db, null!));

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            publisher.EnqueueBatchAsync(Array.Empty<BatchOrderEvent>()));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            publisher.EnqueueBatchAsync(db, Array.Empty<BatchOrderEvent>()));

        var oversized = Enumerable.Range(0, 1001)
            .Select(i => new BatchOrderEvent($"ord-{i}"))
            .ToArray();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            publisher.EnqueueBatchAsync(oversized));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            publisher.EnqueueBatchAsync(db, oversized));

        Assert.Empty(db.ChangeTracker.Entries<OutboxMessage>());
        Assert.Empty(db.ChangeTracker.Entries<OutboxDelivery>());
    }

    [Fact]
    public async Task EnqueueBatchAsync_CancelledToken_ThrowsOperationCanceled_AndStagesNothing()
    {
        await using var provider = BuildProvider();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<BatchTestDbContext>();
        var publisher = scope.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<BatchTestDbContext>>();

        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            publisher.EnqueueBatchAsync(db, [new BatchOrderEvent("ord-1")], cancellationToken: cts.Token));

        Assert.Empty(db.ChangeTracker.Entries<OutboxMessage>());
        Assert.Empty(db.ChangeTracker.Entries<OutboxDelivery>());
    }

    [Fact]
    public async Task EnqueueBatchAsync_UnmappedDbContext_ThrowsInvalidOperation()
    {
        var services = new ServiceCollection();
        services.AddDbContext<UnmappedBatchDbContext>(o =>
            o.UseSqlServer("Server=127.0.0.1;Database=Dummy;Trusted_Connection=True;"));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<UnitDummyTransport>("mem");
            m.AddMessageContract<BatchOrderEvent>();
        });
        services.AddAsterOutbox<UnmappedBatchDbContext>(o => o.DefaultTransport = "mem");

        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<UnmappedBatchDbContext>>();

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            publisher.EnqueueBatchAsync([new BatchOrderEvent("ord-unmapped")]));
        Assert.Contains("not mapped", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task EnqueueBatchAsync_ValidationFailureOnOneItem_StagesZeroRows()
    {
        await using var provider = BuildProvider();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<BatchTestDbContext>();
        var publisher = scope.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<BatchTestDbContext>>();

        // 1. Null element in middle of batch
        BatchOrderEvent[] withNull = [new("ord-0"), null!, new("ord-2")];
        await Assert.ThrowsAsync<ArgumentNullException>(() => publisher.EnqueueBatchAsync(db, withNull));
        Assert.Empty(db.ChangeTracker.Entries<OutboxMessage>());
        Assert.Empty(db.ChangeTracker.Entries<OutboxDelivery>());

        // 2. Invalid SendTo on middle item
        BatchOrderEvent[] batch = [new("ord-0"), new("ord-1"), new("ord-2")];
        await Assert.ThrowsAsync<ArgumentException>(() =>
            publisher.EnqueueBatchAsync(
                db,
                batch,
                m => m.OrderId == "ord-1" ? new OutboxPublishOptions { SendTo = "INVALID ENDPOINT!" } : null));
        Assert.Empty(db.ChangeTracker.Entries<OutboxMessage>());
        Assert.Empty(db.ChangeTracker.Entries<OutboxDelivery>());

        // 3. Unknown transport on middle item
        await Assert.ThrowsAsync<ArgumentException>(() =>
            publisher.EnqueueBatchAsync(
                db,
                batch,
                m => m.OrderId == "ord-2" ? new OutboxPublishOptions { Transports = { "missing-transport" } } : null));
        Assert.Empty(db.ChangeTracker.Entries<OutboxMessage>());
        Assert.Empty(db.ChangeTracker.Entries<OutboxDelivery>());

        // 4. NotBefore > 365 days on middle item
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            publisher.EnqueueBatchAsync(
                db,
                batch,
                m => m.OrderId == "ord-1" ? new OutboxPublishOptions { NotBefore = DateTimeOffset.UtcNow.AddDays(366) } : null));
        Assert.Empty(db.ChangeTracker.Entries<OutboxMessage>());
        Assert.Empty(db.ChangeTracker.Entries<OutboxDelivery>());

        // 5. Reserved header on middle item
        await Assert.ThrowsAsync<ArgumentException>(() =>
            publisher.EnqueueBatchAsync(
                db,
                batch,
                m => m.OrderId == "ord-1"
                    ? new OutboxPublishOptions { Headers = { ["aster-reserved"] = "bad" } }
                    : null));
        Assert.Empty(db.ChangeTracker.Entries<OutboxMessage>());
        Assert.Empty(db.ChangeTracker.Entries<OutboxDelivery>());

        // 6. Duplicate MessageId within the batch
        await Assert.ThrowsAsync<ArgumentException>(() =>
            publisher.EnqueueBatchAsync(
                db,
                batch,
                _ => new OutboxPublishOptions { MessageId = "duplicate-id" }));
        Assert.Empty(db.ChangeTracker.Entries<OutboxMessage>());
        Assert.Empty(db.ChangeTracker.Entries<OutboxDelivery>());
    }

    [Fact]
    public async Task EnqueueBatchAsync_NonJsonSerializer_ThrowsNotSupported_AndStagesNothing()
    {
        var services = new ServiceCollection();
        services.AddDbContext<BatchTestDbContext>(o =>
            o.UseSqlServer("Server=127.0.0.1;Database=Dummy;Trusted_Connection=True;"));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<UnitDummyTransport>("mem");
            m.AddMessageContract<BatchOrderEvent>();
            m.UseSerializer(new BinaryTestSerializer());
        });
        services.AddAsterOutbox<BatchTestDbContext>(o => o.DefaultTransport = "mem");

        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<BatchTestDbContext>();
        var publisher = scope.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<BatchTestDbContext>>();

        await Assert.ThrowsAsync<NotSupportedException>(() =>
            publisher.EnqueueBatchAsync(db, [new BatchOrderEvent("ord-1"), new BatchOrderEvent("ord-2")]));

        Assert.Empty(db.ChangeTracker.Entries<OutboxMessage>());
        Assert.Empty(db.ChangeTracker.Entries<OutboxDelivery>());
    }

    [Fact]
    public async Task EnqueueBatchAsync_Max1000AndMultiTransport_StagesInOrder_SingleSaveChanges()
    {
        var interceptor = new CountingSaveInterceptor();
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 3, 12, 0, 0, TimeSpan.Zero));
        await using var provider = BuildProvider(
            timeProvider: fakeTime,
            configureDb: o => o.AddInterceptors(interceptor),
            configureMessaging: m =>
            {
                m.AddTransport<UnitDummyTransport>("Secondary");
                m.UseDefaultTransport("mem");
            });

        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<BatchTestDbContext>();
        var publisher = scope.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<BatchTestDbContext>>();

        var items = Enumerable.Range(0, 1000)
            .Select(i => new BatchOrderEvent($"ord-{i:D4}"))
            .ToArray();

        // Scoped DbContext overload without explicit dbContext argument
        await publisher.EnqueueBatchAsync(
            items,
            m =>
            {
                fakeTime.Advance(TimeSpan.FromMilliseconds(1));
                var opts = new OutboxPublishOptions
                {
                    MessageId = $"msg-{m.OrderId}",
                    PartitionKey = "pk-1",
                };
                opts.Transports.Add("mem");
                opts.Transports.Add("MEM");
                opts.Transports.Add("secondary");
                return opts;
            });

        // Must NOT have called SaveChangesAsync yet.
        Assert.Equal(0, interceptor.SaveCalls);

        var stagedMessages = db.ChangeTracker.Entries<OutboxMessage>().Select(e => e.Entity).ToList();
        var stagedDeliveries = db.ChangeTracker.Entries<OutboxDelivery>().Select(e => e.Entity).ToList();
        Assert.Equal(1000, stagedMessages.Count);
        Assert.Equal(2000, stagedDeliveries.Count);

        for (var i = 0; i < 1000; i++)
        {
            Assert.Equal($"msg-ord-{i:D4}", stagedMessages[i].MessageId);
            if (i > 0)
            {
                Assert.True(stagedMessages[i].CreatedAtUtc >= stagedMessages[i - 1].CreatedAtUtc);
            }
        }

        // Monotonic UUIDv7 delivery IDs preserve batch order across items.
        for (var i = 1; i < stagedDeliveries.Count; i++)
        {
            Assert.True(stagedDeliveries[i].Id.CompareTo(stagedDeliveries[i - 1].Id) > 0);
        }

        await db.SaveChangesAsync();
        Assert.Equal(1, interceptor.SaveCalls);
        Assert.Equal(1000, interceptor.LastOutboxMessageCount);
        Assert.Equal(2000, interceptor.LastOutboxDeliveryCount);
    }

    [Fact]
    public async Task EnqueueBatchAsync_CancelledMidLoop_ThrowsOperationCanceled_AndStagesNothing()
    {
        await using var provider = BuildProvider();
        await using var scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<BatchTestDbContext>();
        var publisher = scope.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<BatchTestDbContext>>();

        using var cts = new CancellationTokenSource();
        var items = Enumerable.Range(0, 5)
            .Select(i => new BatchOrderEvent($"ord-{i}"))
            .ToArray();

        var seen = 0;
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            publisher.EnqueueBatchAsync(
                db,
                items,
                _ =>
                {
                    if (++seen == 2)
                    {
                        cts.Cancel();
                    }

                    return null;
                },
                cts.Token));

        Assert.Equal(2, seen);
        Assert.Empty(db.ChangeTracker.Entries<OutboxMessage>());
        Assert.Empty(db.ChangeTracker.Entries<OutboxDelivery>());
    }

    [Fact]
    public async Task DiRegistration_OutboxAndBatchPublisher_ShareScopedInstance_AndLegacyInterfaceRemainsImplementable()
    {
        await using var provider = BuildProvider();

        IOutboxPublisher<BatchTestDbContext> singleScope1;
        IOutboxBatchPublisher<BatchTestDbContext> batchScope1;
        await using (var scope1 = provider.CreateAsyncScope())
        {
            singleScope1 = scope1.ServiceProvider.GetRequiredService<IOutboxPublisher<BatchTestDbContext>>();
            batchScope1 = scope1.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<BatchTestDbContext>>();
            Assert.Same(singleScope1, batchScope1);
        }

        await using (var scope2 = provider.CreateAsyncScope())
        {
            var singleScope2 = scope2.ServiceProvider.GetRequiredService<IOutboxPublisher<BatchTestDbContext>>();
            var batchScope2 = scope2.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<BatchTestDbContext>>();
            Assert.Same(singleScope2, batchScope2);
            Assert.NotSame(singleScope1, singleScope2);
        }

        IOutboxPublisher<BatchTestDbContext> legacyOnly = new LegacyOnlyOutboxPublisher();
        Assert.NotNull(legacyOnly);
    }

    private sealed class LegacyOnlyOutboxPublisher : IOutboxPublisher<BatchTestDbContext>
    {
        public Task EnqueueAsync<TMessage>(
            TMessage message,
            OutboxPublishOptions? options = null,
            CancellationToken cancellationToken = default)
            where TMessage : notnull => Task.CompletedTask;

        public Task EnqueueAsync<TMessage>(
            BatchTestDbContext dbContext,
            TMessage message,
            OutboxPublishOptions? options = null,
            CancellationToken cancellationToken = default)
            where TMessage : notnull => Task.CompletedTask;
    }

    private static ServiceProvider BuildProvider(
        TimeProvider? timeProvider = null,
        Action<DbContextOptionsBuilder>? configureDb = null,
        Action<AsterMessagingBuilder>? configureMessaging = null)
    {
        var services = new ServiceCollection();
        if (timeProvider is not null)
        {
            services.AddSingleton(timeProvider);
        }

        services.AddDbContext<BatchTestDbContext>(o =>
        {
            o.UseSqlServer("Server=127.0.0.1;Database=Dummy;Trusted_Connection=True;");
            configureDb?.Invoke(o);
        });
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<UnitDummyTransport>("mem");
            m.AddMessageContract<BatchOrderEvent>();
            configureMessaging?.Invoke(m);
        });
        services.AddAsterOutbox<BatchTestDbContext>(o => o.DefaultTransport = "mem");
        return services.BuildServiceProvider();
    }

    [AsterMessage("unit.batch.order", 1)]
    private sealed record BatchOrderEvent(string OrderId);

    private sealed class BatchTestDbContext(DbContextOptions<BatchTestDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureAsterOutboxEntities(AsterStoreDialect.PostgreSql, excludeFromMigrations: true);
        }
    }

    private sealed class UnmappedBatchDbContext(DbContextOptions<UnmappedBatchDbContext> options) : DbContext(options);

    private sealed class BinaryTestSerializer : IMessageSerializer
    {
        public string ContentType => "application/octet-stream";
        public ReadOnlyMemory<byte> Serialize(object message, Type messageType) => Encoding.UTF8.GetBytes("bin");
        public object Deserialize(ReadOnlyMemory<byte> body, Type messageType) => throw new NotSupportedException();
    }

    private sealed class CountingSaveInterceptor : SaveChangesInterceptor
    {
        public int SaveCalls { get; private set; }
        public int LastOutboxMessageCount { get; private set; }
        public int LastOutboxDeliveryCount { get; private set; }

        public override ValueTask<InterceptionResult<int>> SavingChangesAsync(
            DbContextEventData eventData,
            InterceptionResult<int> result,
            CancellationToken cancellationToken = default)
        {
            SaveCalls++;
            if (eventData.Context is not null)
            {
                LastOutboxMessageCount = eventData.Context.ChangeTracker.Entries<OutboxMessage>().Count();
                LastOutboxDeliveryCount = eventData.Context.ChangeTracker.Entries<OutboxDelivery>().Count();
                eventData.Context.ChangeTracker.AcceptAllChanges();
            }

            return ValueTask.FromResult(InterceptionResult<int>.SuppressWithResult(LastOutboxMessageCount + LastOutboxDeliveryCount));
        }
    }

    private sealed class UnitDummyTransport : IMessageTransport
    {
        public ITransportCapabilities Capabilities { get; } = new TransportCapabilities { PublisherConfirms = true };
        public ITransportPublisher Publisher { get; } = new DummyPublisher();
        public IEndpointProvisioner Provisioner { get; } = new DummyProvisioner();
        public Task Start(string transportName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) => throw new NotSupportedException();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private sealed class DummyPublisher : ITransportPublisher
        {
            public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default)
                => Task.FromResult(new TransportPublishResult(true, true));
            public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default)
                => Task.FromResult(new TransportPublishResult(true, true));
        }

        private sealed class DummyProvisioner : IEndpointProvisioner
        {
            public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) => Task.CompletedTask;
        }
    }
}
