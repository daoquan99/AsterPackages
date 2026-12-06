using Aster.Messaging.Persistence.Dapper.Tests.Fakes;
using Aster.Messaging.Sagas;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using Xunit;

namespace Aster.Messaging.Persistence.Dapper.Tests;

[AsterMessage("test.dapper.sample-event", 1)]
public sealed record SampleDapperEvent(string OrderId);

public sealed class SampleDapperConsumer : IConsumer<SampleDapperEvent>
{
    public Task Consume(ConsumeContext<SampleDapperEvent> context) => Task.CompletedTask;
}

public sealed class SampleDapperSagaData
{
    public string Status { get; set; } = string.Empty;
}

public sealed class SampleDapperSagaData2
{
    public int Step { get; set; }
}

public sealed class DapperDiAndOptionsTests
{
    [Fact]
    public void AddAsterDapperSqlServer_Registers_Core_Services_And_Options()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
            m.AddMessageContract<SampleDapperEvent>();
        });
        services.AddAsterDapperSqlServer("Server=(localdb)\\mssqllocaldb;Database=AsterTest;Encrypt=True");

        using var provider = services.BuildServiceProvider();

        Assert.NotNull(provider.GetService<IOutboxStore>());
        Assert.NotNull(provider.GetService<IOutboxBatchStore>());
        Assert.NotNull(provider.GetService<IOutboxAdmin>());
        Assert.NotNull(provider.GetService<IMessagingCleanupStore>());
        Assert.NotNull(provider.GetService<ISagaCleanupStore>());
        Assert.NotNull(provider.GetService<IDapperOutboxPublisher>());
        Assert.NotNull(provider.GetService<IDapperOutboxBatchPublisher>());
        Assert.NotNull(provider.GetService<IDapperMessagingSchemaInitializer>());
        Assert.Contains(provider.GetServices<IHostedService>(), static s => s.GetType().Name.Contains("StartupValidator", StringComparison.Ordinal));

        using var scope = provider.CreateScope();
        var session = scope.ServiceProvider.GetRequiredService<IDapperConsumeSession>();
        Assert.False(session.IsActive);
        Assert.Null(session.Connection);
        Assert.Null(session.Transaction);
    }

    [Fact]
    public void AddAsterDapperPostgreSql_And_SqlServer_Together_Throws()
    {
        var services = new ServiceCollection();
        services.AddAsterDapperSqlServer("Server=localhost;Database=A;Encrypt=True");

        Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterDapperPostgreSql("Host=localhost;Database=B;Include Error Detail=false"));
    }

    [Fact]
    public void AddAsterDapperOutbox_Without_Provider_Throws_ConfigurationException()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
            m.AddMessageContract<SampleDapperEvent>();
        });
        services.AddAsterDapperOutbox();

        using var provider = services.BuildServiceProvider();
        Assert.Throws<MessagingConfigurationException>(() => provider.GetRequiredService<IOutboxStore>());
    }

    [Fact]
    public void Schema_Validation_Rejects_Invalid_SqlServer_And_PostgreSql_Names()
    {
        var sqlTooLong = new string('a', 129);
        var pgTooLongUtf8 = new string('\u00e9', 32); // 64 UTF-8 bytes (> 63 PostgreSQL NAMEDATALEN limit)

        var s1 = new ServiceCollection();
        s1.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
            m.AddMessageContract<SampleDapperEvent>();
        });
        Assert.Throws<MessagingConfigurationException>(() =>
            s1.AddAsterDapperSqlServer("Server=localhost;Database=A", o => o.Schema = sqlTooLong));

        var s2 = new ServiceCollection();
        s2.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
            m.AddMessageContract<SampleDapperEvent>();
        });
        Assert.Throws<MessagingConfigurationException>(() =>
            s2.AddAsterDapperPostgreSql("Host=localhost;Database=A", o => o.Schema = pgTooLongUtf8));
    }

    [Fact]
    public void Cleanup_Options_Validation_Rejects_Invalid_Retention_Or_Bounds()
    {
        var s1 = new ServiceCollection();
        s1.AddAsterDapperSqlServer("Server=localhost;Database=A");
        Assert.Throws<MessagingConfigurationException>(() =>
            s1.AddAsterDapperMessagingCleanup(o =>
            {
                o.PublishedOutboxRetention = TimeSpan.FromHours(1);
                o.ReplayHorizon = TimeSpan.FromHours(24);
            }));

        var s2 = new ServiceCollection();
        s2.AddAsterDapperSqlServer("Server=localhost;Database=A");
        Assert.Throws<MessagingConfigurationException>(() =>
            s2.AddAsterDapperMessagingCleanup(o => o.BatchSize = 0));
    }

    [Fact]
    public void Inbox_And_SagaStore_Reject_Empty_Registration_Sets()
    {
        var s1 = new ServiceCollection();
        s1.AddAsterDapperSqlServer("Server=localhost;Database=A");
        Assert.Throws<MessagingConfigurationException>(() => s1.AddAsterDapperInbox(_ => { }));

        var s2 = new ServiceCollection();
        s2.AddAsterDapperSqlServer("Server=localhost;Database=A");
        Assert.Throws<MessagingConfigurationException>(() => s2.AddAsterDapperSagaStore(_ => { }));
    }

    [Fact]
    public void PostgreSql_Provider_Logs_Warning_3704_When_IncludeErrorDetail_Enabled_Or_Missing_And_Forces_Safe_Flags()
    {
        var loggerProvider = new CapturingLoggerProvider();
        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(loggerProvider));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
            m.AddMessageContract<SampleDapperEvent>();
        });
        services.AddAsterDapperPostgreSql("Host=localhost;Database=test;Password=SuperSecretValue!;Include Error Detail=true");

        using var sp = services.BuildServiceProvider();
        _ = sp.GetRequiredService<IDapperMessagingSchemaInitializer>();
        var outboxStore = sp.GetRequiredService<IOutboxStore>();
        Assert.NotNull(outboxStore);

        Assert.Contains(loggerProvider.Entries, static e => e.EventId.Id == 3704 && e.Level == LogLevel.Warning);
        Assert.DoesNotContain(loggerProvider.Entries, static e => e.Message.Contains("SuperSecretValue!", StringComparison.Ordinal));
    }

    [Fact]
    public async Task PostgreSql_ConnectionFactory_Preserves_DataSourceConnection_And_DoesNotLog3704()
    {
        var loggerProvider = new CapturingLoggerProvider();
        await using var dataSource = NpgsqlDataSource.Create("Host=localhost;Database=ds;Username=u;Password=SecretFromDataSource");

        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(loggerProvider));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
            m.AddMessageContract<SampleDapperEvent>();
        });
        services.AddAsterDapperPostgreSql(o => o.ConnectionFactory = _ => dataSource.CreateConnection());

        await using var sp = services.BuildServiceProvider();
        var provider = sp.GetRequiredService<IDapperPersistenceProvider>();
        var opts = sp.GetRequiredService<IOptions<AsterDapperMessagingOptions>>().Value;
        var logger = sp.GetRequiredService<ILogger<DapperDiAndOptionsTests>>();

        await using var created = provider.CreateConnection(sp, opts, logger);
        await using var reference = dataSource.CreateConnection();
        Assert.Equal(reference.ConnectionString, created.ConnectionString);
        Assert.DoesNotContain(loggerProvider.Entries, static e => e.EventId.Id == 3704);
    }

    [Fact]
    public async Task AddAsterDapperSagaStore_CalledTwice_ComposesSingleSagaStore_SupportingAllSagas()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
            m.AddMessageContract<SampleDapperEvent>();
        });
        services.AddAsterDapperSqlServer("Server=localhost;Database=A;Encrypt=True", o => o.ValidateSchemaOnStartup = false);
        services.AddAsterDapperSagaStore(o => o.Sagas.Add(typeof(SampleDapperSagaData)));
        services.AddAsterDapperSagaStore(o => o.Sagas.Add(typeof(SampleDapperSagaData2)));

        await using var sp = services.BuildServiceProvider();
        var store = Assert.Single(sp.GetServices<ISagaStore>());
        Assert.True(store.CanStore(typeof(SampleDapperSagaData)));
        Assert.True(store.CanStore(typeof(SampleDapperSagaData2)));
    }
}

internal sealed record LogEntry(EventId EventId, LogLevel Level, string Message);

internal sealed class CapturingLoggerProvider : ILoggerProvider
{
    public List<LogEntry> Entries { get; } = [];

    public ILogger CreateLogger(string categoryName) => new CapturingLogger(Entries);

    public void Dispose() { }

    private sealed class CapturingLogger(List<LogEntry> entries) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            entries.Add(new LogEntry(eventId, logLevel, formatter(state, exception)));
        }
    }
}
