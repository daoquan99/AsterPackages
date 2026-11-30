using Aster.Messaging.Persistence;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.HealthChecks.Tests;

public sealed class AsterMessagingHealthChecksTests
{
    private const string Sentinel = "ASTER-SECRET-SENTINEL";

    [Fact]
    public async Task BusNotStarted_Unhealthy()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("mem"));
        services.AddHealthChecks().AddAsterMessaging();

        await using var sp = services.BuildServiceProvider();
        var hc = sp.GetRequiredService<HealthCheckService>();

        var report = await hc.CheckHealthAsync();
        Assert.Equal(HealthStatus.Unhealthy, report.Status);
        var entry = report.Entries["aster-messaging"];
        Assert.Equal(HealthStatus.Unhealthy, entry.Status);
        Assert.Equal("bus-not-started", entry.Description);
    }

    [Fact]
    public async Task BusNotStarted_HonorsCustomFailureStatusAndTags()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("mem"));
        services.AddHealthChecks().AddAsterMessaging(
            name: "custom-msg",
            failureStatus: HealthStatus.Degraded,
            tags: ["ready"]);

        await using var sp = services.BuildServiceProvider();
        var hc = sp.GetRequiredService<HealthCheckService>();

        var report = await hc.CheckHealthAsync(reg => reg.Tags.Contains("ready"));
        var entry = Assert.Single(report.Entries);
        Assert.Equal("custom-msg", entry.Key);
        Assert.Equal(HealthStatus.Degraded, entry.Value.Status);
        Assert.Equal("bus-not-started", entry.Value.Description);
    }

    [Fact]
    public async Task TransportFaulted_Unhealthy()
    {
        var state = new FakeHealthBusState(
            isStarted: true,
            transports:
            [
                ("mem", new TransportHealth(TransportHealthStatus.Healthy, "healthy")),
                ("rabbit", new TransportHealth(TransportHealthStatus.Unhealthy, "connection-faulted")),
            ]);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IMessageBusState>(state);
        services.AddSingleton<IMessagingTopology>(state);
        services.AddHealthChecks().AddAsterMessaging();

        await using var sp = services.BuildServiceProvider();
        var hc = sp.GetRequiredService<HealthCheckService>();

        var report = await hc.CheckHealthAsync();
        var entry = report.Entries["aster-messaging"];
        Assert.Equal(HealthStatus.Unhealthy, entry.Status);
        Assert.Equal("connection-faulted", entry.Description);
        Assert.Equal("healthy", entry.Data["mem"]);
        Assert.Equal("connection-faulted", entry.Data["rabbit"]);
    }

    [Fact]
    public async Task TransportRecovering_Degraded()
    {
        var state = new FakeHealthBusState(
            isStarted: true,
            transports:
            [
                ("mem", new TransportHealth(TransportHealthStatus.Healthy, "healthy")),
                ("rabbit", new TransportHealth(TransportHealthStatus.Degraded, "recovering")),
            ]);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IMessageBusState>(state);
        services.AddSingleton<IMessagingTopology>(state);
        services.AddHealthChecks().AddAsterMessaging();

        await using var sp = services.BuildServiceProvider();
        var hc = sp.GetRequiredService<HealthCheckService>();

        var report = await hc.CheckHealthAsync();
        var entry = report.Entries["aster-messaging"];
        Assert.Equal(HealthStatus.Degraded, entry.Status);
        Assert.Equal("recovering", entry.Description);
        Assert.Equal("recovering", entry.Data["rabbit"]);
    }

    [Fact]
    public async Task TransportDescription_NotAStableCode_SubstitutedPerStatus()
    {
        var tooLong = new string('a', 65);
        var state = new FakeHealthBusState(
            isStarted: true,
            transports:
            [
                ("ok", new TransportHealth(TransportHealthStatus.Healthy, "Connected to amqp://" + Sentinel + "@broker:5672/")),
                ("slow", new TransportHealth(TransportHealthStatus.Degraded, "Recovering " + Sentinel)),
                ("long", new TransportHealth(TransportHealthStatus.Degraded, tooLong)),
                ("upper", new TransportHealth(TransportHealthStatus.Degraded, "Recovering")),
                ("rabbit", new TransportHealth(TransportHealthStatus.Unhealthy, "user:" + Sentinel + "@host")),
                ("max", new TransportHealth(TransportHealthStatus.Healthy, new string('z', 64))),
                ("code", new TransportHealth(TransportHealthStatus.Healthy, "connected-2")),
            ]);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IMessageBusState>(state);
        services.AddSingleton<IMessagingTopology>(state);
        services.AddHealthChecks().AddAsterMessaging();

        await using var sp = services.BuildServiceProvider();
        var hc = sp.GetRequiredService<HealthCheckService>();

        var report = await hc.CheckHealthAsync();
        var entry = report.Entries["aster-messaging"];
        Assert.Equal(HealthStatus.Unhealthy, entry.Status);
        Assert.Equal("unhealthy", entry.Description);
        Assert.Equal("healthy", entry.Data["ok"]);
        Assert.Equal("degraded", entry.Data["slow"]);
        Assert.Equal("degraded", entry.Data["long"]);
        Assert.Equal("degraded", entry.Data["upper"]);
        Assert.Equal("unhealthy", entry.Data["rabbit"]);
        Assert.Equal(new string('z', 64), entry.Data["max"]);
        Assert.Equal("connected-2", entry.Data["code"]);

        var serialized = string.Join(";", entry.Data.Select(kv => $"{kv.Key}={kv.Value}")) + "|" + entry.Description;
        Assert.DoesNotContain(Sentinel, serialized, StringComparison.Ordinal);
        Assert.DoesNotContain("amqp", serialized, StringComparison.Ordinal);
    }

    [Fact]
    public void AddAsterOutbox_InvalidOptions_ParamNameIsConfigure()
    {
        var builder = new ServiceCollection().AddHealthChecks();
        Assert.Equal("configure", Assert.Throws<ArgumentOutOfRangeException>(() => builder.AddAsterOutbox(o => o.QueryTimeout = TimeSpan.Zero)).ParamName);
        Assert.Equal("configure", Assert.Throws<ArgumentOutOfRangeException>(() => builder.AddAsterOutbox(o => o.DegradedPendingThreshold = 0)).ParamName);
        Assert.Equal("configure", Assert.Throws<ArgumentOutOfRangeException>(() => builder.AddAsterOutbox(o => o.DegradedOldestPendingAge = TimeSpan.Zero)).ParamName);
        Assert.Equal("configure", Assert.Throws<ArgumentOutOfRangeException>(() => builder.AddAsterOutbox(o => o.UnhealthyDeadLetteredThreshold = 0)).ParamName);
    }

    [Fact]
    public async Task NoProbe_Healthy()
    {
        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddAsterMessaging(m => m.AddTransport<NoProbeTransport>("plain"));
                services.AddHealthChecks().AddAsterMessaging();
            })
            .Build();

        await host.StartAsync();
        try
        {
            var hc = host.Services.GetRequiredService<HealthCheckService>();
            var report = await hc.CheckHealthAsync();
            var entry = report.Entries["aster-messaging"];
            Assert.Equal(HealthStatus.Healthy, entry.Status);
            Assert.Equal("healthy", entry.Data["plain"]);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Data_NoHostOrUri()
    {
        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddAsterMessaging(m =>
                    m.AddTransport<SecretBearingTransport>("broker", t => t.SecretConnection = $"amqp://user:{Sentinel}@secret.internal:5672/vhost"));
                services.AddHealthChecks().AddAsterMessaging();
            })
            .Build();

        await host.StartAsync();
        try
        {
            var hc = host.Services.GetRequiredService<HealthCheckService>();
            var report = await hc.CheckHealthAsync();
            var entry = report.Entries["aster-messaging"];
            Assert.Equal(HealthStatus.Degraded, entry.Status);

            // Data must contain only transport names -> status codes; never URIs, hosts, or secrets.
            Assert.Equal(["broker"], entry.Data.Keys.ToArray());
            var serialized = string.Join(";", entry.Data.Select(kv => $"{kv.Key}={kv.Value}")) + "|" + entry.Description;
            Assert.DoesNotContain(Sentinel, serialized, StringComparison.Ordinal);
            Assert.DoesNotContain("amqp://", serialized, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("secret.internal", serialized, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("5672", serialized, StringComparison.Ordinal);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Outbox_BacklogThresholds_Degraded()
    {
        var admin = new FakeOutboxAdmin();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IOutboxAdmin>(admin);
        services.AddHealthChecks().AddAsterOutbox(o =>
        {
            o.DegradedPendingThreshold = 100;
            o.DegradedOldestPendingAge = TimeSpan.FromMinutes(5);
            o.UnhealthyDeadLetteredThreshold = 50;
        });

        await using var sp = services.BuildServiceProvider();
        var hc = sp.GetRequiredService<HealthCheckService>();

        // 1. Below all thresholds => Healthy.
        admin.Stats = new OutboxStatistics(Pending: 99, Leased: 2, DeadLettered: 49, OldestPendingAge: TimeSpan.FromMinutes(4));
        var healthy = (await hc.CheckHealthAsync()).Entries["aster-outbox"];
        Assert.Equal(HealthStatus.Healthy, healthy.Status);

        // 2. Pending >= threshold => Degraded.
        admin.Stats = new OutboxStatistics(Pending: 100, Leased: 0, DeadLettered: 0, OldestPendingAge: TimeSpan.FromSeconds(1));
        var pendingDegraded = (await hc.CheckHealthAsync()).Entries["aster-outbox"];
        Assert.Equal(HealthStatus.Degraded, pendingDegraded.Status);

        // 3. OldestPendingAge >= threshold => Degraded.
        admin.Stats = new OutboxStatistics(Pending: 1, Leased: 0, DeadLettered: 0, OldestPendingAge: TimeSpan.FromMinutes(5));
        var ageDegraded = (await hc.CheckHealthAsync()).Entries["aster-outbox"];
        Assert.Equal(HealthStatus.Degraded, ageDegraded.Status);

        // 4. DeadLettered >= UnhealthyDeadLetteredThreshold => Unhealthy.
        admin.Stats = new OutboxStatistics(Pending: 0, Leased: 0, DeadLettered: 50, OldestPendingAge: null);
        var dlqUnhealthy = (await hc.CheckHealthAsync()).Entries["aster-outbox"];
        Assert.Equal(HealthStatus.Unhealthy, dlqUnhealthy.Status);
    }

    [Fact]
    public async Task Outbox_UsesDispatcherSnapshot_WhenAvailable()
    {
        var adminCalls = 0;
        var admin = new FakeOutboxAdmin
        {
            OnGetStatistics = _ =>
            {
                Interlocked.Increment(ref adminCalls);
                return Task.FromResult(new OutboxStatistics(0, 0, 0, null));
            },
        };

        OutboxStatistics? cached = new(Pending: 150, Leased: 2, DeadLettered: 0, OldestPendingAge: TimeSpan.FromSeconds(10));
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IOutboxAdmin>(admin);
        services.AddKeyedSingleton<Func<OutboxStatistics?>>("aster.outbox.statistics-snapshot", (_, _) => () => cached);
        services.AddHealthChecks().AddAsterOutbox(o => o.DegradedPendingThreshold = 100);

        await using var sp = services.BuildServiceProvider();
        var hc = sp.GetRequiredService<HealthCheckService>();

        // Snapshot available -> used directly without calling IOutboxAdmin.GetStatistics.
        var fromSnapshot = (await hc.CheckHealthAsync()).Entries["aster-outbox"];
        Assert.Equal(HealthStatus.Degraded, fromSnapshot.Status);
        Assert.Equal(150L, fromSnapshot.Data["pending"]);
        Assert.Equal(0, Volatile.Read(ref adminCalls));

        // Snapshot null -> falls back to IOutboxAdmin.GetStatistics.
        cached = null;
        var fallback = (await hc.CheckHealthAsync()).Entries["aster-outbox"];
        Assert.Equal(HealthStatus.Healthy, fallback.Status);
        Assert.Equal(1, Volatile.Read(ref adminCalls));
    }

    [Fact]
    public async Task Outbox_StatsThrows_FailureStatus_NoMessage()
    {
        var admin = new FakeOutboxAdmin
        {
            OnGetStatistics = _ => throw new InvalidOperationException($"SQL boom with {Sentinel}"),
        };
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IOutboxAdmin>(admin);
        services.AddHealthChecks().AddAsterOutbox();

        await using var sp = services.BuildServiceProvider();
        var hc = sp.GetRequiredService<HealthCheckService>();

        var report = await hc.CheckHealthAsync();
        var entry = report.Entries["aster-outbox"];
        Assert.Equal(HealthStatus.Unhealthy, entry.Status);
        Assert.Equal("outbox-statistics-unavailable", entry.Description);
        Assert.Null(entry.Exception);
        Assert.DoesNotContain(Sentinel, entry.Description ?? string.Empty, StringComparison.Ordinal);
        Assert.DoesNotContain("SQL boom", entry.Description ?? string.Empty, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Outbox_StatsTimesOut_ViaFakeTime_FailureStatus()
    {
        var fakeTime = new FakeTimeProvider();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var admin = new FakeOutboxAdmin
        {
            OnGetStatistics = async ct =>
            {
                entered.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, ct);
                return new OutboxStatistics(0, 0, 0, null);
            },
        };

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(fakeTime);
        services.AddSingleton<IOutboxAdmin>(admin);
        services.AddHealthChecks().AddAsterOutbox(o => o.QueryTimeout = TimeSpan.FromSeconds(5));

        await using var sp = services.BuildServiceProvider();
        var hc = sp.GetRequiredService<HealthCheckService>();

        var checkTask = hc.CheckHealthAsync();
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        fakeTime.Advance(TimeSpan.FromSeconds(5));

        var report = await checkTask.WaitAsync(TimeSpan.FromSeconds(5));
        var entry = report.Entries["aster-outbox"];
        Assert.Equal(HealthStatus.Unhealthy, entry.Status);
        Assert.Equal("outbox-statistics-unavailable", entry.Description);
    }

    [Fact]
    public void Extensions_NullOrInvalidArgs_Throw()
    {
        var builder = new ServiceCollection().AddHealthChecks();
        Assert.Throws<ArgumentNullException>(() => AsterMessagingHealthChecksBuilderExtensions.AddAsterMessaging(null!));
        Assert.Throws<ArgumentNullException>(() => AsterMessagingHealthChecksBuilderExtensions.AddAsterOutbox(null!));
        Assert.Throws<ArgumentException>(() => builder.AddAsterMessaging(name: " "));
        Assert.Throws<ArgumentException>(() => builder.AddAsterOutbox(name: " "));
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.AddAsterOutbox(o => o.QueryTimeout = TimeSpan.Zero));
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.AddAsterOutbox(o => o.DegradedPendingThreshold = 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.AddAsterOutbox(o => o.DegradedOldestPendingAge = TimeSpan.Zero));
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.AddAsterOutbox(o => o.UnhealthyDeadLetteredThreshold = 0));
    }

    private sealed class FakeHealthBusState(
        bool isStarted,
        IReadOnlyList<(string Name, TransportHealth Health)> transports) : IMessageBusState, IMessagingTopology
    {
        private readonly Dictionary<string, TransportHealth> _health = transports.ToDictionary(t => t.Name, t => t.Health, StringComparer.OrdinalIgnoreCase);

        public bool IsStarted => isStarted;
        public string DefaultTransport => transports[0].Name;
        public IReadOnlyList<string> Transports => transports.Select(t => t.Name).ToArray();
        public IReadOnlyList<EndpointDefinition> Endpoints => [];
        public IReadOnlyDictionary<string, Type> EndpointConsumers => new Dictionary<string, Type>();

        public Task WhenStarted(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public ITransportCapabilities GetTransportCapabilities(string transportName) => new TransportCapabilities();

        public TransportHealth GetTransportHealth(string transportName) => _health[transportName];
    }

    private sealed class NoProbeTransport : IMessageTransport
    {
        public ITransportCapabilities Capabilities { get; } = new TransportCapabilities { MessagingSystem = "plain_test" };
        public ITransportPublisher Publisher { get; } = new NoOpPublisher();
        public IEndpointProvisioner Provisioner { get; } = new NoOpProvisioner();

        public Task Start(string transportName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) => throw new NotSupportedException();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class SecretBearingTransport : IMessageTransport, ITransportHealthProbe
    {
        public string SecretConnection { get; set; } = string.Empty;
        public ITransportCapabilities Capabilities { get; } = new TransportCapabilities { MessagingSystem = "secret_test" };
        public ITransportPublisher Publisher { get; } = new NoOpPublisher();
        public IEndpointProvisioner Provisioner { get; } = new NoOpProvisioner();

        public TransportHealth GetHealth() => new(TransportHealthStatus.Degraded, "recovering");
        public Task Start(string transportName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) => throw new NotSupportedException();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class NoOpPublisher : ITransportPublisher
    {
        public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            Task.FromResult(new TransportPublishResult(true, true));
        public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
            Task.FromResult(new TransportPublishResult(true, true));
    }

    private sealed class NoOpProvisioner : IEndpointProvisioner
    {
        public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) => Task.CompletedTask;
    }

    private sealed class FakeOutboxAdmin : IOutboxAdmin
    {
        public OutboxStatistics Stats { get; set; } = new(0, 0, 0, null);
        public Func<CancellationToken, Task<OutboxStatistics>>? OnGetStatistics { get; set; }

        public Task<OutboxStatistics> GetStatistics(CancellationToken cancellationToken = default) =>
            OnGetStatistics is not null ? OnGetStatistics(cancellationToken) : Task.FromResult(Stats);

        public Task<IReadOnlyList<OutboxDeadLetteredDelivery>> GetDeadLettered(int maxCount, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<OutboxDeadLetteredDelivery>>([]);

        public Task<int> Replay(IReadOnlyCollection<Guid> deliveryIds, CancellationToken cancellationToken = default) =>
            Task.FromResult(0);

        public Task<bool> CancelScheduled(string messageId, CancellationToken cancellationToken = default) =>
            Task.FromResult(false);
    }
}
