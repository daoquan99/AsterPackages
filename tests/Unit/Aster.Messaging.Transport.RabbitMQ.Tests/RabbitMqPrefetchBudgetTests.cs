using System.Collections.Concurrent;
using Aster.Messaging.Transport;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace Aster.Messaging.Transport.RabbitMQ.Tests;

public sealed class RabbitMqPrefetchBudgetTests
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(10);

    private static EndpointDefinition CreateEndpoint(
        string name = "orders",
        bool temporary = false,
        int? prefetchCount = null,
        int? concurrentMessageLimit = 1) =>
        new(
            name,
            "rmq",
            temporary ? [] : [new MessageContractId("orders.created", 1)],
            PrefetchCount: prefetchCount,
            ConcurrentMessageLimit: concurrentMessageLimit,
            Durable: !temporary)
        {
            Temporary = temporary,
        };

    [Fact]
    public void ConsumerPrefetchMemoryBudgetBytes_DefaultIsNull_OptIn()
    {
        var transport = new RabbitMqTransport();
        Assert.Null(transport.ConsumerPrefetchMemoryBudgetBytes);
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(-1L)]
    [InlineData(long.MinValue)]
    public void ConsumerPrefetchMemoryBudgetBytes_NonPositive_ThrowsArgumentOutOfRange(long invalidValue)
    {
        var transport = new RabbitMqTransport();
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.ConsumerPrefetchMemoryBudgetBytes = invalidValue);
    }

    [Theory]
    [InlineData(null)]
    [InlineData(1L)]
    [InlineData(256L * 1024 * 1024)]
    [InlineData(long.MaxValue)]
    public void ConsumerPrefetchMemoryBudgetBytes_NullOrPositive_Accepted(long? validValue)
    {
        var transport = new RabbitMqTransport
        {
            ConsumerPrefetchMemoryBudgetBytes = validValue,
        };

        Assert.Equal(validValue, transport.ConsumerPrefetchMemoryBudgetBytes);
    }

    [Fact]
    public async Task ConsumerPrefetchMemoryBudgetBytes_SetAfterStart_ThrowsInvalidOperation()
    {
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport()
            .ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (_, _) => Task.FromResult<IConnection>(connection),
        };

        await transport.Start("rmq");

        Assert.Throws<InvalidOperationException>(() => transport.ConsumerPrefetchMemoryBudgetBytes = 64L * 1024 * 1024);
        Assert.Throws<InvalidOperationException>(() => transport.ConsumerPrefetchMemoryBudgetBytes = null);

        await transport.Stop();
    }

    [Theory]
    // Default transport (ConsumerPrefetchMemoryBudgetBytes == null): uncapped formula
    [InlineData(false, 1, 256)]
    [InlineData(false, 4, 256)]
    [InlineData(false, 8, 512)]
    [InlineData(false, 16, 1024)]
    [InlineData(false, 32, 1024)]
    [InlineData(false, 2048, 2048)]
    [InlineData(true, 1, 16)]
    [InlineData(true, 4, 16)]
    [InlineData(true, 16, 64)]
    [InlineData(true, 100, 100)]
    public void ComputeEffectivePrefetch_DefaultNullBudget_MatchesUncappedFormulaAndFloor(
        bool temporary,
        int concurrency,
        ushort expectedPrefetch)
    {
        var transport = new RabbitMqTransport();
        Assert.Null(transport.ConsumerPrefetchMemoryBudgetBytes);

        var ep = CreateEndpoint(
            name: temporary ? "orders.reply" : "orders",
            temporary: temporary,
            prefetchCount: null,
            concurrentMessageLimit: concurrency);

        Assert.Equal(expectedPrefetch, transport.ComputeEffectivePrefetch(ep));
    }

    [Theory]
    // Budget 256 MiB + 16 MiB max message size -> memory cap 16 (with concurrency floor)
    [InlineData(256L * 1024 * 1024, 16 * 1024 * 1024, false, 1, 16)]
    [InlineData(256L * 1024 * 1024, 16 * 1024 * 1024, false, 4, 16)]
    [InlineData(256L * 1024 * 1024, 16 * 1024 * 1024, false, 16, 16)]
    [InlineData(256L * 1024 * 1024, 16 * 1024 * 1024, false, 32, 32)]
    [InlineData(256L * 1024 * 1024, 16 * 1024 * 1024, true, 1, 16)]
    [InlineData(256L * 1024 * 1024, 16 * 1024 * 1024, true, 16, 16)]
    [InlineData(256L * 1024 * 1024, 16 * 1024 * 1024, true, 32, 32)]
    // Budget 256 MiB + 256 KiB max message size -> memory cap 1024 (does not restrict 256..1024)
    [InlineData(256L * 1024 * 1024, 256 * 1024, false, 1, 256)]
    [InlineData(256L * 1024 * 1024, 256 * 1024, false, 4, 256)]
    [InlineData(256L * 1024 * 1024, 256 * 1024, false, 16, 1024)]
    [InlineData(256L * 1024 * 1024, 256 * 1024, false, 32, 1024)]
    [InlineData(256L * 1024 * 1024, 256 * 1024, true, 1, 16)]
    [InlineData(256L * 1024 * 1024, 256 * 1024, true, 16, 64)]
    // Budget 1 byte -> memory cap 1, raised to concurrency floor c
    [InlineData(1L, 16 * 1024 * 1024, false, 1, 1)]
    [InlineData(1L, 16 * 1024 * 1024, false, 4, 4)]
    [InlineData(1L, 16 * 1024 * 1024, false, 16, 16)]
    [InlineData(1L, 16 * 1024 * 1024, true, 1, 1)]
    [InlineData(1L, 16 * 1024 * 1024, true, 16, 16)]
    // Budget long.MaxValue -> clamped in long space before int cast (no overflow)
    [InlineData(long.MaxValue, 16 * 1024 * 1024, false, 1, 256)]
    [InlineData(long.MaxValue, 16 * 1024 * 1024, false, 16, 1024)]
    [InlineData(long.MaxValue, 1, false, 1, 256)]
    [InlineData(long.MaxValue, 1, false, 16, 1024)]
    [InlineData(long.MaxValue, 1, true, 16, 64)]
    // MaxMessageSizeBytes = int.MaxValue with budget -> cap 1 then raised to floor c
    [InlineData(256L * 1024 * 1024, int.MaxValue, false, 1, 1)]
    [InlineData(256L * 1024 * 1024, int.MaxValue, false, 4, 4)]
    [InlineData(256L * 1024 * 1024, int.MaxValue, false, 32, 32)]
    [InlineData(256L * 1024 * 1024, int.MaxValue, true, 1, 1)]
    [InlineData(256L * 1024 * 1024, int.MaxValue, true, 16, 16)]
    public void ComputeEffectivePrefetch_WithBudget_RespectsMemoryCapAndConcurrencyFloor(
        long budgetBytes,
        int maxMessageSizeBytes,
        bool temporary,
        int concurrency,
        ushort expectedPrefetch)
    {
        var transport = new RabbitMqTransport
        {
            ConsumerPrefetchMemoryBudgetBytes = budgetBytes,
            MaxMessageSizeBytes = maxMessageSizeBytes,
        };

        var ep = CreateEndpoint(
            name: temporary ? "orders.reply" : "orders",
            temporary: temporary,
            prefetchCount: null,
            concurrentMessageLimit: concurrency);

        Assert.Equal(expectedPrefetch, transport.ComputeEffectivePrefetch(ep));
    }

    [Theory]
    [InlineData(null, 1, 1, 1)]
    [InlineData(null, 16, 4, 16)]
    [InlineData(null, 65535, 16, 65535)]
    [InlineData(256L * 1024 * 1024, 1, 4, 1)]
    [InlineData(256L * 1024 * 1024, 16, 1, 16)]
    [InlineData(256L * 1024 * 1024, 1024, 16, 1024)]
    [InlineData(256L * 1024 * 1024, 65535, 16, 65535)]
    [InlineData(1L, 1024, 16, 1024)]
    [InlineData(1L, 2, 4, 2)]
    public void ComputeEffectivePrefetch_ExplicitPrefetchCount_UsedVerbatimWithOrWithoutBudget(
        long? budgetBytes,
        int explicitPrefetch,
        int concurrency,
        ushort expectedPrefetch)
    {
        var transport = new RabbitMqTransport
        {
            ConsumerPrefetchMemoryBudgetBytes = budgetBytes,
            MaxMessageSizeBytes = 16 * 1024 * 1024,
        };

        var ep = CreateEndpoint(
            prefetchCount: explicitPrefetch,
            concurrentMessageLimit: concurrency);

        Assert.Equal(expectedPrefetch, transport.ComputeEffectivePrefetch(ep));
    }

    [Fact]
    public async Task AttachConsumer_WhenBudgetCapsPrefetch_Logs4024OnceAcrossReconnect_And4025PerChannelOpen()
    {
        var broker = new FakeRabbitMqBroker();
        var connections = new List<(string? Name, FakeRabbitMqConnection Conn)>();
        var logger = new PrefetchCapturingLogger<RabbitMqTransport>();

        await using var transport = new RabbitMqTransport(logger)
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerPrefetchMemoryBudgetBytes = 256L * 1024 * 1024,
            MaxMessageSizeBytes = 16 * 1024 * 1024,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (factory, _) =>
            {
                var conn = new FakeRabbitMqConnection(broker, factory.ClientProvidedName, factory.TopologyRecoveryFilter);
                connections.Add((factory.ClientProvidedName, conn));
                return Task.FromResult<IConnection>(conn);
            },
        };

        await transport.Start("rmq");
        var conConn = connections.Single(c => c.Name == "svc-consume").Conn;

        var ep = CreateEndpoint(
            name: "orders-capped",
            temporary: false,
            prefetchCount: null,
            concurrentMessageLimit: 4);
        await transport.Provisioner.Provision(ep);

        await using var consumer = transport.CreateConsumer(ep, (_, _) => Task.CompletedTask);
        await consumer.Start();

        var ch1 = conConn.LatestConsumerChannel;
        Assert.NotNull(ch1);
        Assert.Equal((ushort)16, ch1!.PrefetchCount);

        var capLogsAfterFirstOpen = logger.Entries.Where(e => e.EventId.Id == 4024).ToArray();
        Assert.Single(capLogsAfterFirstOpen);
        var capEntry = capLogsAfterFirstOpen[0];
        Assert.Equal(LogLevel.Information, capEntry.Level);
        Assert.Equal("orders-capped", capEntry.GetStateValue<string>("EndpointName"));
        Assert.Equal(256, capEntry.GetStateValue<int>("DesiredPrefetch"));
        Assert.Equal((ushort)16, capEntry.GetStateValue<ushort>("EffectivePrefetch"));
        Assert.Equal(256L * 1024 * 1024, capEntry.GetStateValue<long>("BudgetBytes"));
        Assert.Equal(16 * 1024 * 1024, capEntry.GetStateValue<int>("MaxMessageSizeBytes"));

        var effectiveLogsAfterFirstOpen = logger.Entries.Where(e => e.EventId.Id == 4025).ToArray();
        Assert.Single(effectiveLogsAfterFirstOpen);
        Assert.Equal(LogLevel.Debug, effectiveLogsAfterFirstOpen[0].Level);
        Assert.Equal("orders-capped", effectiveLogsAfterFirstOpen[0].GetStateValue<string>("EndpointName"));
        Assert.Equal((ushort)16, effectiveLogsAfterFirstOpen[0].GetStateValue<ushort>("EffectivePrefetch"));
        Assert.Equal("AutoBudgetCapped", effectiveLogsAfterFirstOpen[0].GetStateValue<string>("Source"));

        // Reconnect: simulate consumer connection drop + recovery -> opens a second channel for the same endpoint.
        await conConn.SimulateConnectionDropAndRecoveryAsync(autoRecoverOldChannels: true);

        using var cts = new CancellationTokenSource(SafetyTimeout);
        while (transport.ConsumerRecoveryCount < 1 || ReferenceEquals(conConn.LatestConsumerChannel, ch1))
        {
            cts.Token.ThrowIfCancellationRequested();
            await Task.Delay(10, cts.Token);
        }

        Assert.NotSame(ch1, conConn.LatestConsumerChannel);
        Assert.Equal((ushort)16, conConn.LatestConsumerChannel!.PrefetchCount);

        // 4024 MUST NOT re-log on reconnect for the same endpoint; 4025 logs on each channel open.
        Assert.Single(logger.Entries, e => e.EventId.Id == 4024);
        var effectiveLogsAfterReconnect = logger.Entries.Where(e => e.EventId.Id == 4025).ToArray();
        Assert.Equal(2, effectiveLogsAfterReconnect.Length);
        Assert.All(effectiveLogsAfterReconnect, e => Assert.Equal("AutoBudgetCapped", e.GetStateValue<string>("Source")));

        // A second distinct capped endpoint on the same transport instance logs its own 4024 once.
        var ep2 = CreateEndpoint(
            name: "invoices-capped",
            temporary: false,
            prefetchCount: null,
            concurrentMessageLimit: 16);
        await transport.Provisioner.Provision(ep2);
        await using var consumer2 = transport.CreateConsumer(ep2, (_, _) => Task.CompletedTask);
        await consumer2.Start();

        var allCapLogs = logger.Entries.Where(e => e.EventId.Id == 4024).ToArray();
        Assert.Equal(2, allCapLogs.Length);
        Assert.Equal("invoices-capped", allCapLogs[1].GetStateValue<string>("EndpointName"));
        Assert.Equal(1024, allCapLogs[1].GetStateValue<int>("DesiredPrefetch"));
        Assert.Equal((ushort)16, allCapLogs[1].GetStateValue<ushort>("EffectivePrefetch"));

        await consumer2.Stop();
        await consumer.Stop();
        await transport.Stop();
    }

    [Theory]
    [InlineData(null, 16 * 1024 * 1024, false, null, 16, 1024, "Auto")]
    [InlineData(1L, 16 * 1024 * 1024, false, 8, 4, 8, "Explicit")]
    [InlineData(256L * 1024 * 1024, 256 * 1024, false, null, 1, 256, "Auto")]
    [InlineData(256L * 1024 * 1024, 16 * 1024 * 1024, true, null, 100, 100, "Auto")]
    public async Task AttachConsumer_WhenNotCappedByBudget_NeverLogs4024_AndLogs4025WithSource(
        long? budgetBytes,
        int maxMessageSizeBytes,
        bool temporary,
        int? explicitPrefetch,
        int concurrency,
        ushort expectedPrefetch,
        string expectedSource)
    {
        var connection = new FakeRabbitMqConnection();
        var logger = new PrefetchCapturingLogger<RabbitMqTransport>();

        await using var transport = new RabbitMqTransport(logger)
        {
            ConsumerPrefetchMemoryBudgetBytes = budgetBytes,
            MaxMessageSizeBytes = maxMessageSizeBytes,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (_, _) => Task.FromResult<IConnection>(connection),
        };

        await transport.Start("rmq");

        var ep = CreateEndpoint(
            name: temporary ? "orders.reply" : "orders",
            temporary: temporary,
            prefetchCount: explicitPrefetch,
            concurrentMessageLimit: concurrency);
        await transport.Provisioner.Provision(ep);

        await using var consumer = transport.CreateConsumer(ep, (_, _) => Task.CompletedTask);
        await consumer.Start();

        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id == 4024);

        var effectiveLogs = logger.Entries.Where(e => e.EventId.Id == 4025).ToArray();
        Assert.Single(effectiveLogs);
        Assert.Equal(LogLevel.Debug, effectiveLogs[0].Level);
        Assert.Equal(ep.Name, effectiveLogs[0].GetStateValue<string>("EndpointName"));
        Assert.Equal(expectedPrefetch, effectiveLogs[0].GetStateValue<ushort>("EffectivePrefetch"));
        Assert.Equal(expectedSource, effectiveLogs[0].GetStateValue<string>("Source"));

        await consumer.Stop();
        await transport.Stop();
    }

    private sealed class PrefetchCapturingLogger<T> : ILogger<T>
    {
        public sealed record CapturedEntry(
            LogLevel Level,
            EventId EventId,
            string Message,
            IReadOnlyDictionary<string, object?> State)
        {
            public TValue GetStateValue<TValue>(string key)
            {
                Assert.True(State.TryGetValue(key, out var raw), $"Missing log state key '{key}'.");
                return Assert.IsType<TValue>(raw);
            }
        }

        private readonly ConcurrentQueue<CapturedEntry> _entries = new();

        public IReadOnlyList<CapturedEntry> Entries => _entries.ToArray();

        public IDisposable BeginScope<TState>(TState state) where TState : notnull => NullScope.Instance;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            var dict = new Dictionary<string, object?>(StringComparer.Ordinal);
            if (state is IEnumerable<KeyValuePair<string, object?>> kvps)
            {
                foreach (var kvp in kvps)
                {
                    dict[kvp.Key] = kvp.Value;
                }
            }

            _entries.Enqueue(new CapturedEntry(logLevel, eventId, formatter(state, exception), dict));
        }

        private sealed class NullScope : IDisposable
        {
            public static readonly NullScope Instance = new();
            public void Dispose() { }
        }
    }
}
