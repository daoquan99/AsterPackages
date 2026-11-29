using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using Testcontainers.RabbitMq;

namespace Aster.Messaging.Transport.RabbitMQ.IntegrationTests;

public sealed class RabbitMqContainerFixture : IAsyncLifetime, IDisposable
{
    public const string RabbitMqImage = "rabbitmq:4.1-management";
    public const string DefaultUsername = "guest";
    public const string DefaultPassword = "guest";

    private static readonly TimeSpan StartupTimeout = TimeSpan.FromMinutes(3);

    private RabbitMqContainer? _container;
    private HttpClient? _managementClient;

    public string ConnectionString { get; private set; } = string.Empty;

    public string Hostname { get; private set; } = string.Empty;

    public int AmqpPort { get; private set; }

    public int ManagementPort { get; private set; }

    public RabbitMqContainer Container => _container ?? throw new InvalidOperationException("RabbitMQ container has not been started.");

    public HttpClient ManagementClient => _managementClient ?? throw new InvalidOperationException("Management client has not been initialized.");

    public async Task InitializeAsync()
    {
        using var cts = new CancellationTokenSource(StartupTimeout);

        _container = new RabbitMqBuilder(RabbitMqImage)
            .WithUsername(DefaultUsername)
            .WithPassword(DefaultPassword)
            .WithPortBinding(15672, assignRandomHostPort: true)
            // Shorten quorum at-least-once dead-letter worker confirm/retry timeout (default 180s) for integration tests.
            .WithEnvironment("RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS", "-rabbit dead_letter_worker_publisher_confirm_timeout 1000")
            .Build();

        await _container.StartAsync(cts.Token);

        Hostname = _container.Hostname;
        AmqpPort = _container.GetMappedPublicPort(5672);
        ManagementPort = _container.GetMappedPublicPort(15672);
        ConnectionString = _container.GetConnectionString();

        _managementClient = CreateManagementClient(Hostname, ManagementPort);

        await ProbeBrokerReadyAsync(ConnectionString, _managementClient, cts.Token);
    }

    public async Task DisposeAsync()
    {
        _managementClient?.Dispose();
        _managementClient = null;
        if (_container is not null)
        {
            await _container.DisposeAsync();
        }
    }

    public void Dispose()
    {
        _managementClient?.Dispose();
        _managementClient = null;
    }

    public static HttpClient CreateManagementClient(string hostname, int managementPort)
    {
        var client = new HttpClient
        {
            BaseAddress = new Uri($"http://{hostname}:{managementPort}/api/"),
            Timeout = TimeSpan.FromSeconds(30),
        };
        var credentials = Convert.ToBase64String(Encoding.ASCII.GetBytes($"{DefaultUsername}:{DefaultPassword}"));
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic", credentials);
        return client;
    }

    public string CreateIsolatedVhostUri(out string vhostName)
    {
        vhostName = $"t-{Guid.NewGuid():N}";
        CreateVhostAsync(vhostName).GetAwaiter().GetResult();
        return BuildVhostUri(vhostName);
    }

    public async Task<(string Uri, string VhostName)> CreateIsolatedVhostAsync(CancellationToken ct = default)
    {
        var vhostName = $"t-{Guid.NewGuid():N}";
        await CreateVhostAsync(vhostName, ct);
        return (BuildVhostUri(vhostName), vhostName);
    }

    public async Task<(string Uri, string VhostName)> CreateIsolatedVhostWithPermissionsAsync(
        string configure,
        string write,
        string read,
        CancellationToken ct = default)
    {
        var vhostName = $"t-{Guid.NewGuid():N}";
        await CreateVhostAsync(vhostName, configure, write, read, ct);
        return (BuildVhostUri(vhostName), vhostName);
    }

    public string BuildVhostUri(string vhostName) =>
        $"amqp://{DefaultUsername}:{DefaultPassword}@{Hostname}:{AmqpPort}/{Uri.EscapeDataString(vhostName)}";

    public Task CreateVhostAsync(string vhostName, CancellationToken ct = default) =>
        CreateVhostAsync(vhostName, ".*", ".*", ".*", ct);

    public async Task CreateVhostAsync(
        string vhostName,
        string configure,
        string write,
        string read,
        CancellationToken ct = default)
    {
        var escaped = Uri.EscapeDataString(vhostName);
        using var createResp = await ManagementClient.PutAsync($"vhosts/{escaped}", new StringContent("{}", Encoding.UTF8, "application/json"), ct);
        createResp.EnsureSuccessStatusCode();

        await SetVhostPermissionsAsync(vhostName, configure, write, read, ct);
    }

    public async Task SetVhostPermissionsAsync(
        string vhostName,
        string configure,
        string write,
        string read,
        CancellationToken ct = default)
    {
        var escaped = Uri.EscapeDataString(vhostName);
        var permBody = JsonSerializer.Serialize(new { configure, write, read });
        using var permResp = await ManagementClient.PutAsync(
            $"permissions/{escaped}/{Uri.EscapeDataString(DefaultUsername)}",
            new StringContent(permBody, Encoding.UTF8, "application/json"),
            ct);
        permResp.EnsureSuccessStatusCode();
    }

    public async Task<JsonDocument> GetQueueInfoAsync(string vhostName, string queueName, CancellationToken ct = default) =>
        await GetQueueInfoAsync(ManagementClient, vhostName, queueName, ct);

    public static async Task<JsonDocument> GetQueueInfoAsync(HttpClient managementClient, string vhostName, string queueName, CancellationToken ct = default)
    {
        var url = $"queues/{Uri.EscapeDataString(vhostName)}/{Uri.EscapeDataString(queueName)}";
        using var resp = await managementClient.GetAsync(url, ct);
        resp.EnsureSuccessStatusCode();
        var json = await resp.Content.ReadAsStringAsync(ct);
        return JsonDocument.Parse(json);
    }

    public Task<JsonDocument> WaitForQueueInfoAsync(
        string vhostName,
        string queueName,
        Func<JsonElement, bool> predicate,
        TimeSpan timeout,
        CancellationToken ct = default) =>
        WaitForQueueInfoAsync(ManagementClient, vhostName, queueName, predicate, timeout, ct);

    public static async Task<JsonDocument> WaitForQueueInfoAsync(
        HttpClient managementClient,
        string vhostName,
        string queueName,
        Func<JsonElement, bool> predicate,
        TimeSpan timeout,
        CancellationToken ct = default)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(timeout);

        while (true)
        {
            cts.Token.ThrowIfCancellationRequested();
            try
            {
                var doc = await GetQueueInfoAsync(managementClient, vhostName, queueName, cts.Token);
                if (predicate(doc.RootElement))
                {
                    return doc;
                }

                doc.Dispose();
            }
            catch (HttpRequestException) when (!cts.Token.IsCancellationRequested)
            {
            }

            await Task.Delay(150, cts.Token);
        }
    }

    public async Task<JsonDocument> GetQueueBindingsAsync(string vhostName, string queueName, CancellationToken ct = default)
    {
        var url = $"queues/{Uri.EscapeDataString(vhostName)}/{Uri.EscapeDataString(queueName)}/bindings";
        using var resp = await ManagementClient.GetAsync(url, ct);
        resp.EnsureSuccessStatusCode();
        var json = await resp.Content.ReadAsStringAsync(ct);
        return JsonDocument.Parse(json);
    }

    public static async Task ProbeBrokerReadyAsync(string amqpUri, HttpClient? managementClient, CancellationToken ct)
    {
        var delay = TimeSpan.FromMilliseconds(200);
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            try
            {
                var factory = new ConnectionFactory { Uri = new Uri(amqpUri) };
                await using var conn = await factory.CreateConnectionAsync(ct);
                await using var ch = await conn.CreateChannelAsync(cancellationToken: ct);
                if (managementClient is not null)
                {
                    using var resp = await managementClient.GetAsync("overview", ct);
                    resp.EnsureSuccessStatusCode();
                }

                return;
            }
            catch (Exception) when (!ct.IsCancellationRequested)
            {
                await Task.Delay(delay, ct);
                delay = TimeSpan.FromMilliseconds(Math.Min(delay.TotalMilliseconds * 1.5, 2000));
            }
        }
    }

    public static TcpListener HoldFreePort(out int port)
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        port = ((IPEndPoint)listener.LocalEndpoint).Port;
        return listener;
    }

    public static int ReserveFreePort()
    {
        using var listener = HoldFreePort(out var port);
        listener.Stop();
        return port;
    }
}

[CollectionDefinition(Name)]
public sealed class RabbitMqSharedFixtures : ICollectionFixture<RabbitMqContainerFixture>
{
    public const string Name = "RabbitMQ Shared";
}

[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class RabbitMqDisruptiveFixtures
{
    public const string Name = "RabbitMQ Disruptive";
}

internal sealed class CapturingLogger<T> : ILogger<T>
{
    public sealed record LogEntry(LogLevel Level, EventId EventId, string Message, Exception? Exception);

    private readonly object _waiterGate = new();
    private readonly ConcurrentQueue<LogEntry> _entries = new();
    private readonly List<(Func<LogEntry, bool> Predicate, TaskCompletionSource<LogEntry> Tcs)> _waiters = [];

    public IReadOnlyList<LogEntry> Entries => _entries.ToArray();

    public Task<LogEntry> WaitForEntryAsync(Func<LogEntry, bool> predicate, TimeSpan timeout)
    {
        TaskCompletionSource<LogEntry> tcs;
        lock (_waiterGate)
        {
            foreach (var existing in _entries)
            {
                if (predicate(existing))
                {
                    return Task.FromResult(existing);
                }
            }

            tcs = new TaskCompletionSource<LogEntry>(TaskCreationOptions.RunContinuationsAsynchronously);
            _waiters.Add((predicate, tcs));
        }

        return tcs.Task.WaitAsync(timeout);
    }

    public IDisposable BeginScope<TState>(TState state)
        where TState : notnull => NullScope.Instance;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        var message = formatter(state, exception);
        var entry = new LogEntry(logLevel, eventId, message, exception);
        _entries.Enqueue(entry);

        lock (_waiterGate)
        {
            for (var i = _waiters.Count - 1; i >= 0; i--)
            {
                if (_waiters[i].Predicate(entry))
                {
                    _waiters[i].Tcs.TrySetResult(entry);
                    _waiters.RemoveAt(i);
                }
            }
        }
    }

    private sealed class NullScope : IDisposable
    {
        public static readonly NullScope Instance = new();

        public void Dispose()
        {
        }
    }
}
