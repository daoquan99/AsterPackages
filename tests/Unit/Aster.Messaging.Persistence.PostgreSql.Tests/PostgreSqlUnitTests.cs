using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.PostgreSql;
using Aster.Messaging.Sagas;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;

namespace Aster.Messaging.Persistence.PostgreSql.Tests;

public sealed class PostgreSqlUnitTests
{
    [Fact]
    public void Model_DialectPostgreSql_NoSqlServerTypes()
    {
        var options = new DbContextOptionsBuilder<AsterPostgreSqlMessagingSchemaDbContext>()
            .UseNpgsql("Host=127.0.0.1;Database=aster_test;Username=postgres;Include Error Detail=false")
            .Options;

        using var db = new AsterPostgreSqlMessagingSchemaDbContext(options);
        var model = db.Model;

        var forbiddenTokens = new[]
        {
            "uniqueidentifier",
            "nvarchar",
            "datetime2",
            "tinyint",
            "sysutcdatetime",
            "rowversion",
        };

        foreach (var entity in model.GetEntityTypes())
        {
            var tableName = entity.GetTableName()!;
            var schema = entity.GetSchema();
            var tableId = StoreObjectIdentifier.Table(tableName, schema);

            foreach (var prop in entity.GetProperties())
            {
                var columnType = prop.GetColumnType(tableId) ?? string.Empty;
                var defaultSql = prop.GetDefaultValueSql(tableId) ?? string.Empty;

                foreach (var forbidden in forbiddenTokens)
                {
                    Assert.DoesNotContain(forbidden, columnType, StringComparison.OrdinalIgnoreCase);
                    Assert.DoesNotContain(forbidden, defaultSql, StringComparison.OrdinalIgnoreCase);
                }

                // "timestamp" alone without "tz" or "with time zone" is SQL Server rowversion / PG timestamp without tz.
                if (string.Equals(columnType, "timestamp", StringComparison.OrdinalIgnoreCase))
                {
                    Assert.Fail($"Unexpected bare 'timestamp' column type on {entity.Name}.{prop.Name}");
                }
            }
        }

        // Verify key PostgreSQL mappings explicitly.
        var msgEntity = model.FindEntityType(typeof(OutboxMessage))!;
        var msgTable = StoreObjectIdentifier.Table("OutboxMessages", "messaging");
        Assert.Equal("uuid", msgEntity.FindProperty(nameof(OutboxMessage.Id))!.GetColumnType(msgTable));
        Assert.Equal("varchar(128)", msgEntity.FindProperty(nameof(OutboxMessage.MessageId))!.GetColumnType(msgTable));
        Assert.Equal("text", msgEntity.FindProperty(nameof(OutboxMessage.Payload))!.GetColumnType(msgTable));
        Assert.Equal("timestamptz", msgEntity.FindProperty(nameof(OutboxMessage.CreatedAtUtc))!.GetColumnType(msgTable));

        var delEntity = model.FindEntityType(typeof(OutboxDelivery))!;
        var delTable = StoreObjectIdentifier.Table("OutboxDeliveries", "messaging");
        var delStatus = delEntity.FindProperty(nameof(OutboxDelivery.Status))!;
        Assert.Equal("smallint", delStatus.GetColumnType(delTable));
        Assert.Equal(typeof(short), delStatus.GetProviderClrType());
        Assert.Equal(typeof(short), delStatus.FindRelationalTypeMapping()?.Converter?.ProviderClrType);
        Assert.Equal("integer", delEntity.FindProperty(nameof(OutboxDelivery.AttemptCount))!.GetColumnType(delTable));
        Assert.Equal("now()", delEntity.FindProperty(nameof(OutboxDelivery.CreatedAtUtc))!.GetDefaultValueSql(delTable));
        Assert.Equal("now()", delEntity.FindProperty(nameof(OutboxDelivery.NextAttemptAtUtc))!.GetDefaultValueSql(delTable));
        Assert.Contains(delEntity.GetIndexes(), i => i.GetDatabaseName() == "IX_OutboxDeliveries_Claim" && i.GetFilter() == "\"Status\" < 2");

        var inboxEntity = model.FindEntityType(typeof(InboxMessage))!;
        var inboxTable = StoreObjectIdentifier.Table("InboxMessages", "messaging");
        Assert.Equal("varchar(200)", inboxEntity.FindProperty(nameof(InboxMessage.ConsumerName))!.GetColumnType(inboxTable));
        Assert.Equal("timestamptz", inboxEntity.FindProperty(nameof(InboxMessage.ProcessedAtUtc))!.GetColumnType(inboxTable));

        var sagaEntity = model.FindEntityType(typeof(SagaStateEntity))!;
        var sagaTable = StoreObjectIdentifier.Table("SagaStates", "messaging");
        Assert.Equal("bytea", sagaEntity.FindProperty(nameof(SagaStateEntity.Version))!.GetColumnType(sagaTable));
        Assert.True(sagaEntity.FindProperty(nameof(SagaStateEntity.Version))!.IsConcurrencyToken);
        Assert.Equal(ValueGenerated.Never, sagaEntity.FindProperty(nameof(SagaStateEntity.Version))!.ValueGenerated);
        Assert.Contains(sagaEntity.GetIndexes(), i => i.GetDatabaseName() == "IX_SagaStates_Completed" && i.GetFilter() == "\"CompletedAtUtc\" IS NOT NULL");
    }

    [Fact]
    public void SchemaValidation_EnforcesPostgreSql63ByteLimit_AndIdentifierRegex()
    {
        // Valid 63 ASCII chars
        PostgreSqlSchemaValidation.ValidateSchema(new string('a', 63), "schema");
        PostgreSqlSchemaValidation.ValidateSchema("messaging_01", "schema");
        Assert.Equal("\"messaging\"", PostgreSqlSchemaValidation.QuoteIdentifier("messaging"));

        // 64 ASCII chars -> invalid
        Assert.Throws<ArgumentException>(() => PostgreSqlSchemaValidation.ValidateSchema(new string('a', 64), "schema"));

        // Invalid syntax / leading digit / hyphen / injection
        Assert.Throws<ArgumentException>(() => PostgreSqlSchemaValidation.ValidateSchema("1messaging", "schema"));
        Assert.Throws<ArgumentException>(() => PostgreSqlSchemaValidation.ValidateSchema("msg-schema", "schema"));
        Assert.Throws<ArgumentException>(() => PostgreSqlSchemaValidation.ValidateSchema("msg\"; DROP TABLE x;--", "schema"));
        Assert.Throws<ArgumentException>(() => PostgreSqlSchemaValidation.ValidateSchema(" ", "schema"));
        Assert.Throws<ArgumentNullException>(() => PostgreSqlSchemaValidation.ValidateSchema(null!, "schema"));
    }

    [Fact]
    public void ConnectionString_Validation_ForcesIncludeErrorDetailFalse_AndEnlistFalse()
    {
        const string secretSentinel = "ASTER-SECRET-SENTINEL";
        var raw = $"Host=db.internal;Port=5432;Database=orders;Username=app;Password={secretSentinel};Include Error Detail=true;Enlist=true";

        var normalized = PostgreSqlSchemaValidation.ValidateAndBuildStoreConnectionString(
            raw,
            disableEnlist: true,
            out var requestedErrorDetail);

        Assert.True(requestedErrorDetail);

        var parsed = new NpgsqlConnectionStringBuilder(normalized);
        Assert.False(parsed.IncludeErrorDetail);
        Assert.False(parsed.Enlist);
        Assert.Equal("db.internal", parsed.Host);
        Assert.Equal("orders", parsed.Database);

        // Null and malformed connection strings throw without leaking secrets.
        Assert.Throws<ArgumentNullException>(() =>
            PostgreSqlSchemaValidation.ValidateAndBuildStoreConnectionString(null!, disableEnlist: true, out _));

        var exMissingHost = Assert.Throws<ArgumentException>(() =>
            PostgreSqlSchemaValidation.ValidateAndBuildStoreConnectionString($"Database=orders;Password={secretSentinel}", disableEnlist: true, out _));
        Assert.Null(exMissingHost.InnerException);
        Assert.DoesNotContain(secretSentinel, exMissingHost.Message, StringComparison.Ordinal);

        var exInvalid = Assert.Throws<ArgumentException>(() =>
            PostgreSqlSchemaValidation.ValidateAndBuildStoreConnectionString($"not-a-valid-conn-string=={secretSentinel}", disableEnlist: true, out _));
        Assert.Null(exInvalid.InnerException);
        Assert.DoesNotContain(secretSentinel, exInvalid.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ServiceRegistration_RegistersAllPostgreSqlServices_AndValidatesArguments()
    {
        var services = new ServiceCollection();
        services.AddAsterPostgreSqlOutboxStore("Host=127.0.0.1;Database=orders;Username=postgres;Include Error Detail=false");
        services.AddAsterPostgreSqlMessagingSchema("Host=127.0.0.1;Database=orders;Username=postgres;Include Error Detail=false");

        Assert.Contains(services, d => d.ServiceType == typeof(IOutboxStore));
        Assert.Contains(services, d => d.ServiceType == typeof(IOutboxBatchStore));
        Assert.Contains(services, d => d.ServiceType == typeof(IOutboxAdmin));
        Assert.Contains(services, d => d.ServiceType == typeof(IMessagingCleanupStore));
        Assert.Contains(services, d => d.ServiceType == typeof(ISagaCleanupStore));
        Assert.Contains(services, d => d.ServiceType == typeof(IDbUniqueViolationClassifier));
        Assert.Contains(services, d => d.ServiceType == typeof(IHostedService));
        Assert.Contains(services, d => d.ServiceType == typeof(AsterPostgreSqlMessagingSchemaDbContext));

        var empty = new ServiceCollection();
        Assert.Throws<ArgumentNullException>(() => empty.AddAsterPostgreSqlOutboxStore(null!));
        Assert.Throws<ArgumentException>(() => empty.AddAsterPostgreSqlOutboxStore("Host=localhost;Database=db", new string('x', 64)));
        Assert.Throws<ArgumentException>(() => empty.AddAsterPostgreSqlMessagingSchema("Host=localhost;Database=db", "bad-schema"));
    }

    [Theory]
    [InlineData("Host=h;Database=d", false)]
    [InlineData("Host=h;Database=d;Include Error Detail=false", true)]
    [InlineData("Host=h;Database=d;Include Error Detail=true", false)]
    [InlineData("Host=h;Database=d;IncludeErrorDetail=false", true)]
    [InlineData("Host=h;Database=d;IncludeErrorDetail=true", false)]
    [InlineData("Host=h;Database=d;include error detail=false", true)]
    [InlineData("Host=h;Database=d;INCLUDE ERROR DETAIL=False", true)]
    [InlineData("Host=h;Database=d; include error detail = FALSE ", true)]
    [InlineData("Host=h;Database=d;includeerrordetail=FALSE", true)]
    [InlineData("Host=h;Database=d;Include  Error  Detail=false", true)]
    [InlineData("Host=h;Database=d;Include Error Detail=0", false)]
    [InlineData("Host=h;Database=d;Include Error Detail=yes", false)]
    [InlineData("Host=h;Database=d;Include Error Detail=", false)]
    [InlineData("Host=h;Database=d;Include Error Detail=false;IncludeErrorDetail=true", false)]
    [InlineData("Host=h;Database=d;Include Error Detail=true;IncludeErrorDetail=false", false)]
    [InlineData("", false)]
    [InlineData(null, false)]
    public void IsIncludeErrorDetailExplicitlyFalse_ParsesRawKeywordsAccurately(string? connectionString, bool expected)
    {
        Assert.Equal(expected, PostgreSqlSchemaValidation.IsIncludeErrorDetailExplicitlyFalse(connectionString));
    }
}
