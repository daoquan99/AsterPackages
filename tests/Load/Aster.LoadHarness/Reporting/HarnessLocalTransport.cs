using System.Collections.Concurrent;
using System.Threading.Channels;
using Aster.Messaging;
using Aster.Messaging.Transport;

namespace Aster.LoadHarness.Reporting;

/// <summary>
/// Minimal channel-backed <see cref="IMessageTransport"/> local to the load harness for non-broker
/// SQL Server scenarios (<c>outbox.sqlserver.enqueue</c>, <c>inbox.sqlserver</c>) and DI capability probing.
/// </summary>
internal sealed class HarnessLocalTransport : IMessageTransport
{
    private readonly ConcurrentDictionary<string, Channel<MessageEnvelope>> _endpoints = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<MessageContractId, List<Channel<MessageEnvelope>>> _bindings = new();
    private readonly List<LocalConsumer> _consumers = [];
    private readonly object _gate = new();
    private string _transportName = "local";
    private bool _stopped;

    public ITransportCapabilities Capabilities { get; } = new TransportCapabilities
    {
        PublisherConfirms = true,
        ConcurrentConsumers = true,
        MessagingSystem = "aster_load_local",
    };

    public ITransportPublisher Publisher => new LocalPublisher(this);

    public IEndpointProvisioner Provisioner => new LocalProvisioner(this);

    public Task Start(string transportName, CancellationToken cancellationToken = default)
    {
        _transportName = transportName;
        return Task.CompletedTask;
    }

    public async Task Stop(CancellationToken cancellationToken = default)
    {
        LocalConsumer[] snapshot;
        lock (_gate)
        {
            if (_stopped)
            {
                return;
            }

            _stopped = true;
            snapshot = [.. _consumers];
        }

        foreach (var ch in _endpoints.Values)
        {
            ch.Writer.TryComplete();
        }

        foreach (var consumer in snapshot)
        {
            await consumer.Stop(cancellationToken).ConfigureAwait(false);
        }
    }

    public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler)
    {
        var channel = _endpoints.GetOrAdd(endpoint.Name, _ => CreateBoundedChannel());
        var consumer = new LocalConsumer(this, endpoint, channel, handler);
        lock (_gate)
        {
            _consumers.Add(consumer);
        }

        return consumer;
    }

    public async ValueTask DisposeAsync() => await Stop().ConfigureAwait(false);

    private static Channel<MessageEnvelope> CreateBoundedChannel() =>
        Channel.CreateBounded<MessageEnvelope>(new BoundedChannelOptions(16_384)
        {
            SingleWriter = false,
            SingleReader = false,
            FullMode = BoundedChannelFullMode.Wait,
        });

    private sealed class LocalProvisioner(HarnessLocalTransport owner) : IEndpointProvisioner
    {
        public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default)
        {
            var channel = owner._endpoints.GetOrAdd(endpoint.Name, _ => CreateBoundedChannel());
            lock (owner._gate)
            {
                foreach (var contract in endpoint.MessageTypes)
                {
                    var list = owner._bindings.GetOrAdd(contract, _ => []);
                    if (!list.Contains(channel))
                    {
                        list.Add(channel);
                    }
                }
            }

            return Task.CompletedTask;
        }
    }

    private sealed class LocalPublisher(HarnessLocalTransport owner) : ITransportPublisher
    {
        public async Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default)
        {
            var contract = new MessageContractId(envelope.MessageType, envelope.SchemaVersion);
            Channel<MessageEnvelope>[] targets;
            lock (owner._gate)
            {
                targets = owner._bindings.TryGetValue(contract, out var list) ? [.. list] : [];
            }

            foreach (var ch in targets)
            {
                await ch.Writer.WriteAsync(envelope, cancellationToken).ConfigureAwait(false);
            }

            return new TransportPublishResult(true, targets.Length > 0);
        }

        public async Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default)
        {
            if (!owner._endpoints.TryGetValue(destination, out var ch))
            {
                return new TransportPublishResult(true, false, "unknown-destination");
            }

            await ch.Writer.WriteAsync(envelope, cancellationToken).ConfigureAwait(false);
            return new TransportPublishResult(true, true);
        }
    }

    private sealed class LocalConsumer(
        HarnessLocalTransport owner,
        EndpointDefinition endpoint,
        Channel<MessageEnvelope> channel,
        TransportMessageHandler handler) : ITransportConsumer
    {
        private readonly CancellationTokenSource _cts = new();
        private Task[]? _workers;

        public EndpointDefinition Endpoint => endpoint;

        public Task Start(CancellationToken cancellationToken = default)
        {
            var concurrency = Math.Max(1, endpoint.ConcurrentMessageLimit ?? 1);
            _workers = new Task[concurrency];
            for (var i = 0; i < concurrency; i++)
            {
                _workers[i] = Task.Run(async () =>
                {
                    await foreach (var env in channel.Reader.ReadAllAsync(_cts.Token).ConfigureAwait(false))
                    {
                        var msg = new TransportMessage(env, owner._transportName, endpoint.Name, 1);
                        await handler(msg, _cts.Token).ConfigureAwait(false);
                    }
                }, _cts.Token);
            }

            return Task.CompletedTask;
        }

        public async Task Stop(CancellationToken cancellationToken = default)
        {
            await _cts.CancelAsync().ConfigureAwait(false);
            if (_workers is not null)
            {
                try
                {
                    await Task.WhenAll(_workers).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Expected during consumer shutdown.
                }
            }
        }

        public async ValueTask DisposeAsync()
        {
            await Stop().ConfigureAwait(false);
            _cts.Dispose();
        }
    }
}
