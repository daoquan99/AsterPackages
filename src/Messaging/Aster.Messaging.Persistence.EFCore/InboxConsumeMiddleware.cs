using System.Collections.Concurrent;
using System.Data;
using System.Data.Common;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

internal sealed class InboxTestHooks
{
    public Func<Task>? BeforeCommit { get; set; }

    public Func<Task>? AfterCommit { get; set; }
}

internal sealed class InboxOptionsHolder<TDbContext>
    where TDbContext : DbContext
{
    public InboxOptionsHolder(AsterInboxOptions options)
    {
        Schema = options.Schema;
        Consumers = new HashSet<Type>(options.Consumers);
        DuplicateCheck = options.DuplicateCheck;
    }

    public string Schema { get; }

    public HashSet<Type> Consumers { get; }

    public InboxDuplicateCheck DuplicateCheck { get; }
}

internal sealed class InboxConsumeMiddleware<TDbContext> : IConsumeMiddleware
    where TDbContext : DbContext
{
    private const string SqlServerProviderName = "Microsoft.EntityFrameworkCore.SqlServer";
    private const string PostgreSqlProviderName = "Npgsql.EntityFrameworkCore.PostgreSQL";

    private static readonly ConcurrentDictionary<(string ProviderName, string Schema, string TableName), InboxSqlSpec> SqlCache = new();

    private readonly Dictionary<Type, (string Schema, InboxDuplicateCheck DuplicateCheck)> _consumers;
    private readonly IDbUniqueViolationClassifier _uniqueViolationClassifier;
    private readonly ILogger<InboxConsumeMiddleware<TDbContext>> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly InboxTestHooks? _testHooks;

    public InboxConsumeMiddleware(
        IEnumerable<InboxOptionsHolder<TDbContext>> optionsHolders,
        IDbUniqueViolationClassifier uniqueViolationClassifier,
        ILogger<InboxConsumeMiddleware<TDbContext>>? logger = null,
        TimeProvider? timeProvider = null,
        InboxTestHooks? testHooks = null)
    {
        ArgumentNullException.ThrowIfNull(optionsHolders);
        ArgumentNullException.ThrowIfNull(uniqueViolationClassifier);

        _consumers = new Dictionary<Type, (string Schema, InboxDuplicateCheck DuplicateCheck)>();
        foreach (var holder in optionsHolders)
        {
            foreach (var consumer in holder.Consumers)
            {
                _consumers.TryAdd(consumer, (holder.Schema, holder.DuplicateCheck));
            }
        }

        _uniqueViolationClassifier = uniqueViolationClassifier;
        _logger = logger ?? NullLogger<InboxConsumeMiddleware<TDbContext>>.Instance;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _testHooks = testHooks;
    }

    internal Func<Task>? BeforeCommit { get; set; }

    internal Func<Task>? AfterCommit { get; set; }

    public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);

        if (!_consumers.TryGetValue(context.ConsumerType, out var consumerConfig))
        {
            await next().ConfigureAwait(false);
            return;
        }

        var dbContext = context.Services.GetRequiredService<TDbContext>();
        var ct = context.ConsumeContext.CancellationToken;
        var messageId = context.ConsumeContext.Envelope.MessageId;
        var messageType = context.ConsumeContext.Envelope.MessageType;

        var sqlSpec = ResolveSqlSpec(dbContext, consumerConfig.Schema);
        var strategy = dbContext.Database.CreateExecutionStrategy();

        if (consumerConfig.DuplicateCheck == InboxDuplicateCheck.CheckFirst)
        {
            var alreadyProcessed = sqlSpec is not null
                ? (strategy.RetriesOnFailure
                    ? await strategy.ExecuteAsync(() => CheckInboxExistsFastAsync(
                        dbContext,
                        sqlSpec,
                        context.EndpointName,
                        context.TransportName,
                        messageId,
                        ct)).ConfigureAwait(false)
                    : await CheckInboxExistsFastAsync(
                        dbContext,
                        sqlSpec,
                        context.EndpointName,
                        context.TransportName,
                        messageId,
                        ct).ConfigureAwait(false))
                : await dbContext.Set<InboxMessage>()
                    .AsNoTracking()
                    .AnyAsync(
                        m => m.ConsumerName == context.EndpointName
                            && m.TransportName == context.TransportName
                            && m.MessageId == messageId,
                        ct)
                    .ConfigureAwait(false);

            if (alreadyProcessed)
            {
                PersistenceLog.InboxDuplicateSuppressed(
                    _logger,
                    messageId,
                    messageType,
                    context.EndpointName,
                    context.TransportName);
                return;
            }
        }

        var suppressedDuplicate = false;

        if (strategy.RetriesOnFailure)
        {
            await strategy.ExecuteAsync(async () =>
            {
                suppressedDuplicate = await ExecuteAttemptAsync(
                    dbContext,
                    sqlSpec,
                    context.EndpointName,
                    context.TransportName,
                    messageId,
                    messageType,
                    next,
                    ct).ConfigureAwait(false);
            }).ConfigureAwait(false);
        }
        else
        {
            suppressedDuplicate = await ExecuteAttemptAsync(
                dbContext,
                sqlSpec,
                context.EndpointName,
                context.TransportName,
                messageId,
                messageType,
                next,
                ct).ConfigureAwait(false);
        }

        if (!suppressedDuplicate)
        {
            var afterCommit = AfterCommit ?? _testHooks?.AfterCommit;
            if (afterCommit is not null)
            {
                await afterCommit().ConfigureAwait(false);
            }
        }
    }

    private async Task<bool> ExecuteAttemptAsync(
        TDbContext dbContext,
        InboxSqlSpec? sqlSpec,
        string endpointName,
        string transportName,
        string messageId,
        string messageType,
        Func<Task> next,
        CancellationToken ct)
    {
        // Clear any tracked state from a previous failed attempt before starting a new attempt.
        dbContext.ChangeTracker.Clear();

        var transaction = await dbContext.Database.BeginTransactionAsync(ct).ConfigureAwait(false);
        await using (transaction.ConfigureAwait(false))
        {
            var inserted = sqlSpec is not null
                ? await TryInsertInboxFastAsync(
                    dbContext,
                    sqlSpec,
                    endpointName,
                    transportName,
                    messageId,
                    messageType,
                    ct).ConfigureAwait(false)
                : await TryInsertInboxViaEfAsync(
                    dbContext,
                    endpointName,
                    transportName,
                    messageId,
                    messageType,
                    ct).ConfigureAwait(false);

            if (!inserted)
            {
                await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
                dbContext.ChangeTracker.Clear();
                PersistenceLog.InboxDuplicateSuppressed(
                    _logger,
                    messageId,
                    messageType,
                    endpointName,
                    transportName);
                return true;
            }

            await next().ConfigureAwait(false);

            if (dbContext.ChangeTracker.HasChanges())
            {
                await dbContext.SaveChangesAsync(ct).ConfigureAwait(false);
            }

            var beforeCommit = BeforeCommit ?? _testHooks?.BeforeCommit;
            if (beforeCommit is not null)
            {
                await beforeCommit().ConfigureAwait(false);
            }

            // Never cancel commit mid-flight once work is ready to commit.
            await transaction.CommitAsync(CancellationToken.None).ConfigureAwait(false);
            return false;
        }
    }

    private async Task<bool> TryInsertInboxFastAsync(
        TDbContext dbContext,
        InboxSqlSpec spec,
        string endpointName,
        string transportName,
        string messageId,
        string messageType,
        CancellationToken ct)
    {
        try
        {
            var infra = (IInfrastructure<IServiceProvider>)dbContext;
            var rawCommandBuilder = infra.Instance.GetRequiredService<IRawSqlCommandBuilder>();
            var relationalConnection = infra.Instance.GetRequiredService<IRelationalConnection>();
            var commandLogger = infra.Instance.GetService<IRelationalCommandDiagnosticsLogger>();

            var parameters = CreateInsertParameters(
                relationalConnection.DbConnection,
                spec.IsPostgreSql,
                endpointName,
                transportName,
                messageId,
                messageType,
                _timeProvider.GetUtcNow());

            var rawCommand = rawCommandBuilder.Build(spec.InsertIfNotExistsSql, parameters);
            var paramObject = new RelationalCommandParameterObject(
                relationalConnection,
                rawCommand.ParameterValues,
                readerColumns: null,
                context: dbContext,
                logger: commandLogger);

            var scalar = await rawCommand.RelationalCommand
                .ExecuteScalarAsync(paramObject, ct)
                .ConfigureAwait(false);

            return scalar is not null && scalar is not DBNull;
        }
        catch (DbException ex) when (IsInboxDbExceptionDuplicate(ex))
        {
            return false;
        }
    }

    private async Task<bool> TryInsertInboxViaEfAsync(
        TDbContext dbContext,
        string endpointName,
        string transportName,
        string messageId,
        string messageType,
        CancellationToken ct)
    {
        var inboxMessage = new InboxMessage
        {
            ConsumerName = endpointName,
            TransportName = transportName,
            MessageId = messageId,
            MessageType = messageType,
            ProcessedAtUtc = _timeProvider.GetUtcNow().UtcDateTime,
        };

        dbContext.Add(inboxMessage);

        var trackedCount = dbContext.ChangeTracker.Entries().Count();
        if (trackedCount != 1)
        {
            throw new InvalidOperationException(
                $"Expected exactly one tracked InboxMessage entry before inbox insert, found {trackedCount}.");
        }

        try
        {
            await dbContext.SaveChangesAsync(ct).ConfigureAwait(false);
            return true;
        }
        catch (DbUpdateException ex) when (IsInboxDuplicate(ex))
        {
            return false;
        }
    }

    private static async Task<bool> CheckInboxExistsFastAsync(
        TDbContext dbContext,
        InboxSqlSpec spec,
        string endpointName,
        string transportName,
        string messageId,
        CancellationToken ct)
    {
        var infra = (IInfrastructure<IServiceProvider>)dbContext;
        var rawCommandBuilder = infra.Instance.GetRequiredService<IRawSqlCommandBuilder>();
        var relationalConnection = infra.Instance.GetRequiredService<IRelationalConnection>();
        var commandLogger = infra.Instance.GetService<IRelationalCommandDiagnosticsLogger>();

        var parameters = CreateCheckParameters(
            relationalConnection.DbConnection,
            endpointName,
            transportName,
            messageId);

        var rawCommand = rawCommandBuilder.Build(spec.CheckExistsSql, parameters);
        var paramObject = new RelationalCommandParameterObject(
            relationalConnection,
            rawCommand.ParameterValues,
            readerColumns: null,
            context: dbContext,
            logger: commandLogger);

        var scalar = await rawCommand.RelationalCommand
            .ExecuteScalarAsync(paramObject, ct)
            .ConfigureAwait(false);

        return scalar is not null && scalar is not DBNull;
    }

    private static object[] CreateInsertParameters(
        DbConnection connection,
        bool isPostgreSql,
        string endpointName,
        string transportName,
        string messageId,
        string messageType,
        DateTimeOffset processedAtUtc)
    {
        var p0 = CreateStringParameter(connection, "p0", endpointName, PersistenceSchemaValidation.MaxConsumerNameLength);
        var p1 = CreateStringParameter(connection, "p1", transportName, 128);
        var p2 = CreateStringParameter(connection, "p2", messageId, 128);
        var p3 = CreateStringParameter(connection, "p3", messageType, 256);

        var p4 = CreateParameter(connection);
        p4.ParameterName = "p4";
        if (isPostgreSql)
        {
            p4.DbType = DbType.DateTimeOffset;
            p4.Value = processedAtUtc.ToUniversalTime();
        }
        else
        {
            p4.DbType = DbType.DateTime2;
            p4.Value = processedAtUtc.UtcDateTime;
        }

        return [p0, p1, p2, p3, p4];
    }

    private static object[] CreateCheckParameters(
        DbConnection connection,
        string endpointName,
        string transportName,
        string messageId)
    {
        var p0 = CreateStringParameter(connection, "p0", endpointName, PersistenceSchemaValidation.MaxConsumerNameLength);
        var p1 = CreateStringParameter(connection, "p1", transportName, 128);
        var p2 = CreateStringParameter(connection, "p2", messageId, 128);
        return [p0, p1, p2];
    }

    private static DbParameter CreateStringParameter(DbConnection connection, string name, string value, int fixedSize)
    {
        var param = CreateParameter(connection);
        param.ParameterName = name;
        param.DbType = DbType.String;
        param.Size = Math.Max(fixedSize, value.Length);
        param.Value = value;
        return param;
    }

    private static DbParameter CreateParameter(DbConnection connection)
    {
        var factory = DbProviderFactories.GetFactory(connection);
        if (factory?.CreateParameter() is { } param)
        {
            return param;
        }

        using var cmd = connection.CreateCommand();
        return cmd.CreateParameter();
    }

    private static InboxSqlSpec? ResolveSqlSpec(TDbContext dbContext, string configuredSchema)
    {
        var providerName = dbContext.Database.ProviderName;
        if (!string.Equals(providerName, SqlServerProviderName, StringComparison.Ordinal)
            && !string.Equals(providerName, PostgreSqlProviderName, StringComparison.Ordinal))
        {
            return null;
        }

        var entityType = dbContext.Model.FindEntityType(typeof(InboxMessage));
        var schema = entityType?.GetSchema() ?? configuredSchema;
        var tableName = entityType?.GetTableName() ?? "InboxMessages";

        return SqlCache.GetOrAdd(
            (providerName!, schema ?? string.Empty, tableName),
            static (key, et) =>
            {
                if (!string.IsNullOrEmpty(key.Schema))
                {
                    PersistenceSchemaValidation.ValidateSchema(key.Schema, nameof(schema));
                }

                PersistenceSchemaValidation.ValidateSchema(key.TableName, nameof(tableName));

                var storeObject = et is not null && StoreObjectIdentifier.Create(et, StoreObjectType.Table) is { } created
                    ? created
                    : StoreObjectIdentifier.Table(key.TableName, string.IsNullOrEmpty(key.Schema) ? null : key.Schema);

                var consumerCol = GetValidatedColumnName(et, storeObject, nameof(InboxMessage.ConsumerName));
                var transportCol = GetValidatedColumnName(et, storeObject, nameof(InboxMessage.TransportName));
                var messageIdCol = GetValidatedColumnName(et, storeObject, nameof(InboxMessage.MessageId));
                var messageTypeCol = GetValidatedColumnName(et, storeObject, nameof(InboxMessage.MessageType));
                var processedAtCol = GetValidatedColumnName(et, storeObject, nameof(InboxMessage.ProcessedAtUtc));

                var isPg = string.Equals(key.ProviderName, PostgreSqlProviderName, StringComparison.Ordinal);
                if (isPg)
                {
                    var table = string.IsNullOrEmpty(key.Schema)
                        ? $"\"{key.TableName}\""
                        : $"\"{key.Schema}\".\"{key.TableName}\"";

                    return new InboxSqlSpec(
                        IsPostgreSql: true,
                        InsertIfNotExistsSql: $$"""
                            INSERT INTO {{table}} ("{{consumerCol}}", "{{transportCol}}", "{{messageIdCol}}", "{{messageTypeCol}}", "{{processedAtCol}}")
                            VALUES ({0}, {1}, {2}, {3}, {4})
                            ON CONFLICT ("{{consumerCol}}", "{{transportCol}}", "{{messageIdCol}}") DO NOTHING
                            RETURNING 1;
                            """,
                        CheckExistsSql: $$"""
                            SELECT 1
                            FROM {{table}}
                            WHERE "{{consumerCol}}" = {0} AND "{{transportCol}}" = {1} AND "{{messageIdCol}}" = {2}
                            LIMIT 1;
                            """);
                }

                var sqlTable = string.IsNullOrEmpty(key.Schema)
                    ? $"[{key.TableName}]"
                    : $"[{key.Schema}].[{key.TableName}]";

                return new InboxSqlSpec(
                    IsPostgreSql: false,
                    InsertIfNotExistsSql: $$"""
                        INSERT INTO {{sqlTable}} ([{{consumerCol}}], [{{transportCol}}], [{{messageIdCol}}], [{{messageTypeCol}}], [{{processedAtCol}}])
                        OUTPUT 1
                        SELECT {0}, {1}, {2}, {3}, {4}
                        WHERE NOT EXISTS (
                            SELECT 1 FROM {{sqlTable}}
                            WHERE [{{consumerCol}}] = {0} AND [{{transportCol}}] = {1} AND [{{messageIdCol}}] = {2}
                        );
                        """,
                    CheckExistsSql: $$"""
                        SELECT TOP (1) 1
                        FROM {{sqlTable}}
                        WHERE [{{consumerCol}}] = {0} AND [{{transportCol}}] = {1} AND [{{messageIdCol}}] = {2};
                        """);
            },
            entityType);
    }

    private static string GetValidatedColumnName(IEntityType? entityType, StoreObjectIdentifier storeObject, string propertyName)
    {
        var columnName = entityType?.FindProperty(propertyName)?.GetColumnName(storeObject) ?? propertyName;
        return PersistenceSchemaValidation.ValidateSchema(columnName, propertyName);
    }

    private bool IsInboxDuplicate(DbUpdateException ex) =>
        ex.Entries.Count == 1
        && ex.Entries[0].Entity is InboxMessage
        && _uniqueViolationClassifier.IsUniqueViolation(ex, PersistenceSchemaValidation.InboxPrimaryKeyName);

    private bool IsInboxDbExceptionDuplicate(DbException ex) =>
        _uniqueViolationClassifier.IsUniqueViolation(
            new DbUpdateException(ex.Message, ex),
            PersistenceSchemaValidation.InboxPrimaryKeyName);

    private sealed record InboxSqlSpec(bool IsPostgreSql, string InsertIfNotExistsSql, string CheckExistsSql);
}
