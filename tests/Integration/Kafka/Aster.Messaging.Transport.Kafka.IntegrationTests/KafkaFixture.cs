using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Logging;
using Testcontainers.Kafka;

namespace Aster.Messaging.Transport.Kafka.IntegrationTests;

/// <summary>
/// Shared single-broker KRaft container fixture for non-disruptive Kafka integration tests.
/// Image tag <c>confluentinc/cp-kafka:7.9.0</c>, with instant initial rebalance and auto-create disabled (§R1.16).
/// </summary>
public sealed class KafkaSharedContainerFixture : IAsyncLifetime
{
    public const string KafkaImage = "confluentinc/cp-kafka:7.9.0";
    public static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(60);

    private readonly KafkaContainer _container = new KafkaBuilder(KafkaImage)
        .WithKRaft()
        .WithEnvironment("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
        .WithEnvironment("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
        .WithCleanUp(true)
        .Build();

    public string BootstrapServers { get; private set; } = string.Empty;

    public async Task InitializeAsync()
    {
        await _container.StartAsync();
        BootstrapServers = new Uri(_container.GetBootstrapAddress()).Authority;
    }

    public async Task DisposeAsync()
    {
        await _container.DisposeAsync();
    }

    public KafkaTransport CreateTransport(
        Action<KafkaTransport>? configure = null,
        ILogger<KafkaTransport>? logger = null,
        int defaultPartitionCount = 3)
    {
        var transport = new KafkaTransport(logger)
            .BootstrapServers(BootstrapServers);
        transport.ConsumerGroupPrefix = $"it.{Guid.NewGuid():N}.";
        transport.DefaultPartitionCount = defaultPartitionCount;
        configure?.Invoke(transport);
        return transport;
    }

    public IAdminClient CreateAdminClient() =>
        new AdminClientBuilder(new AdminClientConfig { BootstrapServers = BootstrapServers }).Build();

    public async Task DeleteAllNonInternalTopicsAsync()
    {
        if (string.IsNullOrEmpty(BootstrapServers))
        {
            return;
        }

        using var admin = CreateAdminClient();
        Metadata meta;
        try
        {
            meta = admin.GetMetadata(TimeSpan.FromSeconds(10));
        }
        catch
        {
            return;
        }

        var topics = meta.Topics
            .Select(static t => t.Topic)
            .Where(static name => !string.IsNullOrEmpty(name) && !name.StartsWith("__", StringComparison.Ordinal))
            .ToArray();

        if (topics.Length == 0)
        {
            return;
        }

        try
        {
            await admin.DeleteTopicsAsync(topics, new DeleteTopicsOptions { RequestTimeout = TimeSpan.FromSeconds(10) });
        }
        catch (DeleteTopicsException)
        {
            // Ignore topics that were already removed concurrently.
        }
        catch
        {
            return;
        }

        // Wait until Kafka metadata reflects deletion so subsequent tests reusing endpoint names see clean topics.
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
        while (DateTime.UtcNow < deadline)
        {
            try
            {
                var after = admin.GetMetadata(TimeSpan.FromSeconds(5));
                var remaining = after.Topics.Any(t => topics.Contains(t.Topic, StringComparer.Ordinal));
                if (!remaining)
                {
                    break;
                }
            }
            catch
            {
                break;
            }

            await Task.Delay(50);
        }
    }

    public static int FindUnusedTcpPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    public static KafkaBuilder CreateStandaloneKafkaBuilder(int? hostPort = null)
    {
        var builder = new KafkaBuilder(KafkaImage)
            .WithKRaft()
            .WithEnvironment("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
            .WithEnvironment("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
            .WithCleanUp(true);

        if (hostPort.HasValue)
        {
            builder = builder.WithPortBinding(hostPort.Value, KafkaBuilder.KafkaPort);
        }

        return builder;
    }

    public static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout, string failureMessage)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (!condition())
        {
            if (DateTime.UtcNow >= deadline)
            {
                throw new TimeoutException(failureMessage);
            }

            await Task.Delay(25);
        }
    }
}

[CollectionDefinition(Name)]
public sealed class KafkaSharedFixtures : ICollectionFixture<KafkaSharedContainerFixture>
{
    public const string Name = "KafkaSharedFixtures";
}

public sealed class KafkaDisruptiveCoordinator : IAsyncLifetime
{
    public Task InitializeAsync() => Task.CompletedTask;

    public Task DisposeAsync() => Task.CompletedTask;
}

[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class KafkaDisruptiveFixtures : ICollectionFixture<KafkaDisruptiveCoordinator>
{
    public const string Name = "KafkaDisruptiveFixtures";
}

internal sealed record CapturedLogEntry(
    EventId EventId,
    LogLevel Level,
    string Message,
    Exception? Exception,
    IReadOnlyList<string> Scopes);

internal sealed class CapturingLogger<T> : ILogger<T>, IExternalScopeProvider
{
    private readonly AsyncLocal<ScopeNode?> _currentScope = new();

    private sealed class ScopeNode(object? state, ScopeNode? parent)
    {
        public object? State { get; } = state;
        public ScopeNode? Parent { get; } = parent;
    }

    private sealed class ScopeDisposable(AsyncLocal<ScopeNode?> slot, ScopeNode? previous) : IDisposable
    {
        public void Dispose() => slot.Value = previous;
    }

    public ConcurrentQueue<CapturedLogEntry> Entries { get; } = new();

    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => Push(state);

    public bool IsEnabled(LogLevel logLevel) => logLevel != LogLevel.None;

    public void Log<TState>(
        LogLevel logLevel,
        EventId eventId,
        TState state,
        Exception? exception,
        Func<TState, Exception?, string> formatter)
    {
        var scopes = new List<string>();
        ForEachScope((obj, list) => list.Add(obj?.ToString() ?? string.Empty), scopes);
        Entries.Enqueue(new CapturedLogEntry(eventId, logLevel, formatter(state, exception), exception, scopes));
    }

    public void ForEachScope<TState>(Action<object?, TState> callback, TState state)
    {
        var list = new List<object?>();
        for (var node = _currentScope.Value; node is not null; node = node.Parent)
        {
            list.Add(node.State);
        }

        for (var i = list.Count - 1; i >= 0; i--)
        {
            callback(list[i], state);
        }
    }

    public IDisposable Push(object? state)
    {
        var prev = _currentScope.Value;
        _currentScope.Value = new ScopeNode(state, prev);
        return new ScopeDisposable(_currentScope, prev);
    }
}
