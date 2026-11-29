using System.Collections.Concurrent;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Tests;

[AsterMessage("orders.created", 1)]
public sealed record OrderCreated(string OrderId, decimal Amount);

[AsterMessage("orders.created", 2)]
public sealed record OrderCreatedV2(string OrderId, decimal Amount, string Currency);

[AsterMessage("orders.cancelled", 1)]
public sealed record OrderCancelled(string OrderId);

[AsterMessage("orders.created", 1)]
public sealed record DuplicateOrderCreated(string OrderId);

public sealed record UnattributedMessage(string Value);

[AsterMessage("audit.logged", 1)]
public sealed record AuditLogged(string Action);

[AsterMessage("sentinel.ping", 1)]
public sealed record SentinelPing(string Id);

internal static class TestAsync
{
    public static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(10);

    public static TaskCompletionSource NewTcs() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public static TaskCompletionSource<T> NewTcs<T>() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);
}

internal sealed class CapturingLoggerProvider : ILoggerProvider
{
    private readonly ConcurrentQueue<string> _entries = new();
    private readonly ConcurrentQueue<(LogLevel Level, EventId EventId, string Message)> _records = new();

    public IReadOnlyCollection<string> Entries => _entries.ToArray();

    public IReadOnlyCollection<(LogLevel Level, EventId EventId, string Message)> Records => _records.ToArray();

    public ILogger CreateLogger(string categoryName) => new CapturingLogger(_entries, _records);

    public void Dispose() { }

    private sealed class CapturingLogger(
        ConcurrentQueue<string> entries,
        ConcurrentQueue<(LogLevel Level, EventId EventId, string Message)> records) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            var message = formatter(state, exception);
            entries.Enqueue(message);
            records.Enqueue((logLevel, eventId, message));
            if (exception is not null)
            {
                entries.Enqueue(exception.ToString());
            }
        }
    }
}

internal sealed class FakeTransport : IMessageTransport
{
    public TransportCapabilities MutableCapabilities { get; set; } = new()
    {
        PublisherConfirms = true,
        NativeDeadLettering = true,
        ConcurrentConsumers = true,
    };

    public bool ConfirmPublishes { get; set; } = true;
    public bool RouteSends { get; set; } = true;
    public int StartCount { get; private set; }
    public int StopCount { get; private set; }
    public int ConsumerStartCount { get; private set; }
    public int ProvisionCount { get; private set; }
    public List<MessageEnvelope> PublishedEnvelopes { get; } = [];

    public ITransportCapabilities Capabilities => MutableCapabilities;
    public ITransportPublisher Publisher { get; }
    public IEndpointProvisioner Provisioner { get; }

    public FakeTransport()
    {
        Publisher = new FakePublisher(this);
        Provisioner = new FakeProvisioner(this);
    }

    public Task Start(string transportName, CancellationToken cancellationToken = default)
    {
        StartCount++;
        return Task.CompletedTask;
    }

    public Task Stop(CancellationToken cancellationToken = default)
    {
        StopCount++;
        return Task.CompletedTask;
    }

    public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
        new FakeConsumer(this, endpoint);

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private sealed class FakePublisher(FakeTransport owner) : ITransportPublisher
    {
        public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default)
        {
            owner.PublishedEnvelopes.Add(envelope);
            return Task.FromResult(new TransportPublishResult(owner.ConfirmPublishes, true, owner.ConfirmPublishes ? null : "nack"));
        }

        public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default)
        {
            owner.PublishedEnvelopes.Add(envelope);
            return Task.FromResult(new TransportPublishResult(owner.ConfirmPublishes, owner.RouteSends, owner.RouteSends ? null : "unroutable"));
        }
    }

    private sealed class FakeProvisioner(FakeTransport owner) : IEndpointProvisioner
    {
        public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default)
        {
            owner.ProvisionCount++;
            return Task.CompletedTask;
        }
    }

    private sealed class FakeConsumer(FakeTransport owner, EndpointDefinition endpoint) : ITransportConsumer
    {
        public EndpointDefinition Endpoint => endpoint;

        public Task Start(CancellationToken cancellationToken = default)
        {
            owner.ConsumerStartCount++;
            return Task.CompletedTask;
        }

        public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}

internal static class HostFactory
{
    public static IHost CreateHost(
        Action<AsterMessagingBuilder> configureMessaging,
        Action<IServiceCollection>? configureServices = null)
    {
        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        configureServices?.Invoke(builder.Services);
        builder.Services.AddAsterMessaging(configureMessaging);
        return builder.Build();
    }
}
