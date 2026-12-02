using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using Testcontainers.Redis;

namespace Aster.Messaging.Transport.Redis.IntegrationTests;

[CollectionDefinition(RedisTestGroup.Name)]
public sealed class RedisTestGroup : ICollectionFixture<RedisSharedContainerFixture>
{
    public const string Name = "Redis";
}

public sealed class RedisSharedContainerFixture : IAsyncLifetime
{
    public const string RedisImage = "redis:7.4-alpine";
    public static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(60);

    private readonly RedisContainer _container = new RedisBuilder(RedisImage)
        .Build();

    public string EndPoint { get; private set; } = string.Empty;

    public async Task InitializeAsync()
    {
        using var cts = new CancellationTokenSource(SafetyTimeout);
        await _container.StartAsync(cts.Token);
        EndPoint = $"{_container.Hostname}:{_container.GetMappedPublicPort(6379)}";
        await WaitForRedisReadyAsync(EndPoint, password: null, cts.Token);
    }

    public async Task DisposeAsync()
    {
        await _container.DisposeAsync();
    }

    public static string NewPrefix()
    {
        // KeyPrefix regex: ^[a-z0-9]+([.-][a-z0-9]+)*$, <= 32 chars.
        return $"t{Guid.NewGuid():N}"[..16];
    }

    internal RedisTransport CreateTransport(
        string keyPrefix,
        ILogger<RedisTransport>? logger = null,
        RedisTestHooks? hooks = null)
    {
        var transport = new RedisTransport(logger)
            .EndPoints(EndPoint);
        transport.KeyPrefix = keyPrefix;
        if (hooks is not null)
        {
            transport.TestHooks = hooks;
        }

        return transport;
    }

    public async Task<ConnectionMultiplexer> ConnectAdminAsync(string? password = null)
    {
        return await ConnectAdminAsync(EndPoint, password);
    }

    public static async Task<ConnectionMultiplexer> ConnectAdminAsync(string endpoint, string? password = null)
    {
        var options = ConfigurationOptions.Parse(endpoint);
        options.AllowAdmin = true;
        if (!string.IsNullOrEmpty(password))
        {
            options.Password = password;
        }

        return await ConnectionMultiplexer.ConnectAsync(options);
    }

    public static async Task WaitForRedisReadyAsync(string endpoint, string? password, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await using var conn = await ConnectAdminAsync(endpoint, password);
                await conn.GetDatabase().PingAsync();
                return;
            }
            catch (Exception) when (!ct.IsCancellationRequested)
            {
                await Task.Delay(150, ct);
            }
        }
    }

    public static int AllocateFreeTcpPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}

internal sealed class CapturingLoggerProvider : ILoggerProvider
{
    public ConcurrentQueue<CapturedLog> Entries { get; } = new();

    public ILogger CreateLogger(string categoryName) => new CategoryLogger(categoryName, Entries);

    public void Dispose()
    {
    }

    public CapturingLogger<T> For<T>() => new(typeof(T).FullName ?? typeof(T).Name, Entries);

    private sealed class CategoryLogger(string category, ConcurrentQueue<CapturedLog> entries) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => new ScopeHandle(state, entries);

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            entries.Enqueue(new CapturedLog(category, logLevel, eventId, formatter(state, exception), state?.ToString(), exception?.ToString()));
        }
    }

    private sealed class ScopeHandle : IDisposable
    {
        public ScopeHandle(object state, ConcurrentQueue<CapturedLog> entries)
        {
            entries.Enqueue(new CapturedLog("Scope", LogLevel.Trace, default, state.ToString() ?? string.Empty, state.ToString(), null));
        }

        public void Dispose()
        {
        }
    }
}

internal sealed class CapturingLogger<T>(string category, ConcurrentQueue<CapturedLog> entries) : ILogger<T>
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
        entries.Enqueue(new CapturedLog(category, logLevel, eventId, formatter(state, exception), state?.ToString(), exception?.ToString()));
    }
}

internal sealed record CapturedLog(
    string Category,
    LogLevel Level,
    EventId EventId,
    string Message,
    string? StateString,
    string? ExceptionString);
