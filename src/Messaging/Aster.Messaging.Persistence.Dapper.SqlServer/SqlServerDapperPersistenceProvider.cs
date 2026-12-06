using System.Collections.Frozen;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Aster.Messaging.Sagas;
using Dapper;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Persistence.Dapper.SqlServer;

internal sealed partial class SqlServerDapperPersistenceProvider : IDapperPersistenceProvider
{
    internal const string ProviderNameValue = "SqlServer";
    private const int SqlDeadlockErrorNumber = 1205;
    private const int SqlUniqueViolationNumber = 2627;
    private const int SqlUniqueIndexNumber = 2601;
    private const int MaxBatchMarkChunkSize = 500;
    private static readonly int[] BatchMarkBuckets = [8, 32, 128, 500];
    private const int EnqueueMessagesChunkSize = 150;
    private const int EnqueueDeliveriesChunkSize = 200;
    private const string InitialScriptName = "0001_InitialSchema.sql";
    private const string InitialScriptResourceName = "Aster.Messaging.Persistence.Dapper.SqlServer.Scripts.0001_InitialSchema.sql";

    [GeneratedRegex(@"\A[A-Za-z_][A-Za-z0-9_]{0,127}\z", RegexOptions.CultureInvariant)]
    private static partial Regex SqlServerSchemaRegex();

    private static readonly IReadOnlyDictionary<string, string> EmptyHeaders = FrozenDictionary<string, string>.Empty;

    public string ProviderName => ProviderNameValue;

    public bool SupportsBulkInsert(DbConnection connection, DbTransaction transaction) =>
        connection is SqlConnection && transaction is SqlTransaction;

    public static void ValidateSchemaNameStatic(string? schema, List<string> errors)
    {
        var before = errors.Count;
        DapperSchemaValidation.ValidateCommonSchema(schema, ProviderNameValue, errors);
        if (errors.Count > before || schema is null)
        {
            return;
        }

        if (!SqlServerSchemaRegex().IsMatch(schema))
        {
            errors.Add($"Dapper SqlServer schema '{schema}' must match '\\A[A-Za-z_][A-Za-z0-9_]{{0,127}}\\z'.");
        }
    }

    public void ValidateSchemaName(string? schema, List<string> errors) => ValidateSchemaNameStatic(schema, errors);

    private static string RequireValidSchema(string schema)
    {
        var errors = new List<string>();
        ValidateSchemaNameStatic(schema, errors);
        if (errors.Count > 0)
        {
            throw new ArgumentException(errors[0], nameof(schema));
        }

        return schema;
    }

    public DbConnection CreateConnection(IServiceProvider serviceProvider, AsterDapperMessagingOptions options, ILogger logger)
    {
        ArgumentNullException.ThrowIfNull(options);
        _ = logger;

        if (options.ConnectionFactory is not null)
        {
            var conn = options.ConnectionFactory(serviceProvider)
                ?? throw new InvalidOperationException("AsterDapperMessagingOptions.ConnectionFactory returned null.");
            return conn;
        }

        if (string.IsNullOrWhiteSpace(options.ConnectionString))
        {
            throw new MessagingConfigurationException(["SQL Server Dapper connection string must be provided."]);
        }

        return new SqlConnection(ValidateAndBuildConnectionString(options.ConnectionString));
    }

    internal static string ValidateAndBuildConnectionString(string connectionString)
    {
        try
        {
            var builder = new SqlConnectionStringBuilder(connectionString);
            if (string.IsNullOrWhiteSpace(builder.DataSource))
            {
                throw new MessagingConfigurationException(["SQL Server connection string is missing a Data Source."]);
            }

            builder.Enlist = false;
            return builder.ConnectionString;
        }
        catch (MessagingConfigurationException)
        {
            throw;
        }
        catch (Exception)
        {
            // Never leak connection string credentials via exception message or inner exception.
            throw new MessagingConfigurationException(["SQL Server connection string is invalid."]);
        }
    }

    public bool IsTransientConflict(Exception exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is SqlException sqlEx)
            {
                if (sqlEx.Number == SqlDeadlockErrorNumber)
                {
                    return true;
                }

                foreach (SqlError err in sqlEx.Errors)
                {
                    if (err.Number == SqlDeadlockErrorNumber)
                    {
                        return true;
                    }
                }
            }
        }

        return false;
    }

    public async Task EnsureSchemaAsync(DbConnection connection, string schema, TimeSpan commandTimeout, CancellationToken cancellationToken)
    {
        var validated = RequireValidSchema(schema);
        var template = LoadEmbeddedScript(InitialScriptResourceName);
        var scriptSql = template
            .Replace("__SCHEMA_LITERAL__", validated.Replace("'", "''", StringComparison.Ordinal), StringComparison.Ordinal)
            .Replace("__SCHEMA__", validated, StringComparison.Ordinal);

        var timeoutSec = ToTimeoutSeconds(commandTimeout);
        var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
        await using (tx.ConfigureAwait(false))
        {
            var lockParams = new DynamicParameters();
            lockParams.Add("@resource", $"AsterDapperSchema:{validated}", DbType.String, size: 255);
            await connection.ExecuteAsync(new CommandDefinition(
                """
                DECLARE @rc int;
                EXEC @rc = sp_getapplock @Resource = @resource, @LockMode = N'Exclusive', @LockOwner = N'Transaction', @LockTimeout = 30000;
                IF @rc < 0
                BEGIN
                    THROW 50000, 'Failed to acquire Dapper schema initialization lock.', 1;
                END;
                """,
                lockParams,
                tx,
                timeoutSec,
                cancellationToken: cancellationToken)).ConfigureAwait(false);

            await connection.ExecuteAsync(new CommandDefinition(
                scriptSql,
                transaction: tx,
                commandTimeout: timeoutSec,
                cancellationToken: cancellationToken)).ConfigureAwait(false);

            var versionSql = $"""
                IF NOT EXISTS (SELECT 1 FROM [{validated}].[__AsterDapperSchemaVersions] WHERE [ScriptName] = @scriptName)
                BEGIN
                    INSERT INTO [{validated}].[__AsterDapperSchemaVersions] ([ScriptName]) VALUES (@scriptName);
                END;
                """;
            var vp = new DynamicParameters();
            vp.Add("@scriptName", InitialScriptName, DbType.String, size: 256);
            await connection.ExecuteAsync(new CommandDefinition(
                versionSql,
                vp,
                tx,
                timeoutSec,
                cancellationToken: cancellationToken)).ConfigureAwait(false);

            await tx.CommitAsync(CancellationToken.None).ConfigureAwait(false);
        }
    }

    public async Task<IReadOnlyList<string>> ValidateStartupSchemaAsync(
        DbConnection connection,
        string schema,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var validated = RequireValidSchema(schema);
        var timeoutSec = ToTimeoutSeconds(commandTimeout);
        var issues = new List<string>();

        const string sql = """
            SELECT
                CASE WHEN EXISTS (SELECT 1 FROM sys.schemas WHERE name = @schema) THEN 1 ELSE 0 END AS SchemaExists,
                CASE WHEN OBJECT_ID(QUOTENAME(@schema) + N'.[OutboxMessages]', N'U') IS NOT NULL THEN 1 ELSE 0 END AS HasOutboxMessages,
                CASE WHEN OBJECT_ID(QUOTENAME(@schema) + N'.[OutboxDeliveries]', N'U') IS NOT NULL THEN 1 ELSE 0 END AS HasOutboxDeliveries,
                CASE WHEN OBJECT_ID(QUOTENAME(@schema) + N'.[InboxMessages]', N'U') IS NOT NULL THEN 1 ELSE 0 END AS HasInboxMessages,
                CASE WHEN OBJECT_ID(QUOTENAME(@schema) + N'.[SagaStates]', N'U') IS NOT NULL THEN 1 ELSE 0 END AS HasSagaStates,
                CASE WHEN COL_LENGTH(QUOTENAME(@schema) + N'.[OutboxDeliveries]', N'Sequence') IS NOT NULL THEN 1 ELSE 0 END AS HasSequenceColumn,
                CASE WHEN EXISTS (
                    SELECT 1 FROM sys.indexes
                    WHERE object_id = OBJECT_ID(QUOTENAME(@schema) + N'.[OutboxDeliveries]')
                      AND name = N'IX_OutboxDeliveries_Claim'
                ) THEN 1 ELSE 0 END AS HasClaimIndex,
                CASE WHEN EXISTS (
                    SELECT 1 FROM sys.indexes
                    WHERE object_id = OBJECT_ID(QUOTENAME(@schema) + N'.[OutboxMessages]')
                      AND name = N'UX_OutboxMessages_MessageId'
                ) THEN 1 ELSE 0 END AS HasMessageIdIndex;
            """;

        var parameters = new DynamicParameters();
        parameters.Add("@schema", validated, DbType.String, size: 128);

        var row = await connection.QuerySingleAsync<StartupSchemaRow>(new CommandDefinition(
            sql,
            parameters,
            commandTimeout: timeoutSec,
            cancellationToken: cancellationToken)).ConfigureAwait(false);

        if (row.SchemaExists == 0)
        {
            issues.Add($"Schema '{validated}' does not exist");
            return issues;
        }

        if (row.HasOutboxMessages == 0)
        {
            issues.Add($"Table '{validated}.OutboxMessages' is missing");
        }

        if (row.HasOutboxDeliveries == 0)
        {
            issues.Add($"Table '{validated}.OutboxDeliveries' is missing");
        }
        else if (row.HasSequenceColumn == 0)
        {
            issues.Add($"Column '{validated}.OutboxDeliveries.Sequence' is missing (apply AddOutboxDeliverySequence migration or schema update)");
        }

        if (row.HasInboxMessages == 0)
        {
            issues.Add($"Table '{validated}.InboxMessages' is missing");
        }

        if (row.HasSagaStates == 0)
        {
            issues.Add($"Table '{validated}.SagaStates' is missing");
        }

        if (row.HasOutboxDeliveries != 0 && row.HasClaimIndex == 0)
        {
            issues.Add($"Index 'IX_OutboxDeliveries_Claim' on '{validated}.OutboxDeliveries' is missing");
        }

        if (row.HasOutboxMessages != 0 && row.HasMessageIdIndex == 0)
        {
            issues.Add($"Index 'UX_OutboxMessages_MessageId' on '{validated}.OutboxMessages' is missing");
        }

        return issues;
    }

    public async Task EnqueueSingleAsync(
        DbConnection connection,
        DbTransaction transaction,
        string schema,
        OutboxMessageRecord message,
        IReadOnlyList<OutboxDeliveryRecord> deliveries,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var validated = RequireValidSchema(schema);
        var timeoutSec = ToTimeoutSeconds(commandTimeout);

        var mp = BuildMessageParameters(message);
        ValidateDeliveries(deliveries);

        if (deliveries.Count == 0)
        {
            var singleSql = $"""
                INSERT INTO [{validated}].[OutboxMessages]
                    ([Id], [MessageId], [MessageType], [SchemaVersion], [ContentType], [Payload], [Headers], [CreatedAtUtc], [CorrelationId], [CausationId], [TraceParent], [TenantId], [PartitionKey])
                VALUES
                    (@Id, @MessageId, @MessageType, @SchemaVersion, @ContentType, @Payload, @Headers, @CreatedAtUtc, @CorrelationId, @CausationId, @TraceParent, @TenantId, @PartitionKey);
                """;
            await connection.ExecuteAsync(new CommandDefinition(singleSql, mp, transaction, timeoutSec, cancellationToken: cancellationToken))
                .ConfigureAwait(false);
            return;
        }

        if (deliveries.Count <= EnqueueDeliveriesChunkSize)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var savepointName = DapperGuidGenerator.CreateSavepointName();
            var sb = new StringBuilder(deliveries.Count * 110 + 576);
            sb.Append("SAVE TRANSACTION ").Append(savepointName).AppendLine(";")
                .AppendLine("BEGIN TRY")
                .Append("INSERT INTO [").Append(validated).Append("].[OutboxMessages] ")
                .Append("([Id], [MessageId], [MessageType], [SchemaVersion], [ContentType], [Payload], [Headers], [CreatedAtUtc], [CorrelationId], [CausationId], [TraceParent], [TenantId], [PartitionKey]) ")
                .AppendLine("VALUES (@Id, @MessageId, @MessageType, @SchemaVersion, @ContentType, @Payload, @Headers, @CreatedAtUtc, @CorrelationId, @CausationId, @TraceParent, @TenantId, @PartitionKey);");
            AppendDeliveriesOrderedInsertSql(sb, mp, validated, deliveries, offset: 0, count: deliveries.Count);
            sb.AppendLine()
                .AppendLine("END TRY")
                .AppendLine("BEGIN CATCH")
                .AppendLine("    IF @@TRANCOUNT > 0 AND XACT_STATE() = 1")
                .Append("        ROLLBACK TRANSACTION ").Append(savepointName).AppendLine(";")
                .AppendLine("    THROW;")
                .Append("END CATCH;");

            try
            {
                await connection.ExecuteAsync(new CommandDefinition(sb.ToString(), mp, transaction, timeoutSec, cancellationToken: cancellationToken))
                    .ConfigureAwait(false);
            }
            catch
            {
                // A TDS attention signal (CommandTimeout or mid-batch CancellationToken) aborts the SQL batch without
                // entering T-SQL BEGIN CATCH; roll back this call's unique savepoint with CancellationToken.None.
                // If cancellation occurred before SqlClient sent the batch, SQL Server reports 6401 ("no such savepoint")
                // harmlessly without touching any earlier savepoint in the caller transaction.
                await TryRollbackSavepointAsync(connection, transaction, savepointName, timeoutSec).ConfigureAwait(false);
                throw;
            }
            return;
        }

        await ExecuteInSavepointAsync(
            connection,
            transaction,
            timeoutSec,
            async () =>
            {
                var msgSql = $"""
                    INSERT INTO [{validated}].[OutboxMessages]
                        ([Id], [MessageId], [MessageType], [SchemaVersion], [ContentType], [Payload], [Headers], [CreatedAtUtc], [CorrelationId], [CausationId], [TraceParent], [TenantId], [PartitionKey])
                    VALUES
                        (@Id, @MessageId, @MessageType, @SchemaVersion, @ContentType, @Payload, @Headers, @CreatedAtUtc, @CorrelationId, @CausationId, @TraceParent, @TenantId, @PartitionKey);
                    """;
                await connection.ExecuteAsync(new CommandDefinition(msgSql, mp, transaction, timeoutSec, cancellationToken: cancellationToken))
                    .ConfigureAwait(false);
                await EnqueueDeliveriesMultiRowCoreAsync(connection, transaction, validated, deliveries, timeoutSec, cancellationToken)
                    .ConfigureAwait(false);
            },
            cancellationToken).ConfigureAwait(false);
    }

    public async Task EnqueueBatchMultiRowAsync(
        DbConnection connection,
        DbTransaction transaction,
        string schema,
        IReadOnlyList<OutboxMessageRecord> messages,
        IReadOnlyList<OutboxDeliveryRecord> deliveries,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var validated = RequireValidSchema(schema);
        var timeoutSec = ToTimeoutSeconds(commandTimeout);

        ValidateMessages(messages);
        ValidateDeliveries(deliveries);

        await ExecuteInSavepointAsync(
            connection,
            transaction,
            timeoutSec,
            async () =>
            {
                for (var offset = 0; offset < messages.Count; offset += EnqueueMessagesChunkSize)
                {
                    var count = Math.Min(EnqueueMessagesChunkSize, messages.Count - offset);
                    var sb = new StringBuilder(count * 120 + 256);
                    sb.Append("INSERT INTO [").Append(validated).Append("].[OutboxMessages] ")
                        .Append("([Id], [MessageId], [MessageType], [SchemaVersion], [ContentType], [Payload], [Headers], [CreatedAtUtc], [CorrelationId], [CausationId], [TraceParent], [TenantId], [PartitionKey]) VALUES ");

                    var dp = new DynamicParameters();
                    for (var i = 0; i < count; i++)
                    {
                        if (i > 0)
                        {
                            sb.Append(',');
                        }

                        var suffix = i.ToString(CultureInfo.InvariantCulture);
                        sb.Append("(@id").Append(suffix)
                            .Append(",@mid").Append(suffix)
                            .Append(",@mty").Append(suffix)
                            .Append(",@sv").Append(suffix)
                            .Append(",@ct").Append(suffix)
                            .Append(",@pl").Append(suffix)
                            .Append(",@hd").Append(suffix)
                            .Append(",@ca").Append(suffix)
                            .Append(",@cid").Append(suffix)
                            .Append(",@cau").Append(suffix)
                            .Append(",@tp").Append(suffix)
                            .Append(",@tid").Append(suffix)
                            .Append(",@pk").Append(suffix).Append(')');

                        AddIndexedMessageParameters(dp, suffix, messages[offset + i]);
                    }

                    sb.Append(';');
                    await connection.ExecuteAsync(new CommandDefinition(sb.ToString(), dp, transaction, timeoutSec, cancellationToken: cancellationToken))
                        .ConfigureAwait(false);
                }

                await EnqueueDeliveriesMultiRowCoreAsync(connection, transaction, validated, deliveries, timeoutSec, cancellationToken)
                    .ConfigureAwait(false);
            },
            cancellationToken).ConfigureAwait(false);
    }

    private static async Task EnqueueDeliveriesMultiRowCoreAsync(
        DbConnection connection,
        DbTransaction transaction,
        string validatedSchema,
        IReadOnlyList<OutboxDeliveryRecord> deliveries,
        int timeoutSec,
        CancellationToken cancellationToken)
    {
        for (var offset = 0; offset < deliveries.Count; offset += EnqueueDeliveriesChunkSize)
        {
            var count = Math.Min(EnqueueDeliveriesChunkSize, deliveries.Count - offset);
            var sb = new StringBuilder(count * 110 + 256);
            var dp = new DynamicParameters();
            AppendDeliveriesOrderedInsertSql(sb, dp, validatedSchema, deliveries, offset, count);

            await connection.ExecuteAsync(new CommandDefinition(sb.ToString(), dp, transaction, timeoutSec, cancellationToken: cancellationToken))
                .ConfigureAwait(false);
        }
    }

    private static void AppendDeliveriesOrderedInsertSql(
        StringBuilder sb,
        DynamicParameters dp,
        string validatedSchema,
        IReadOnlyList<OutboxDeliveryRecord> deliveries,
        int offset,
        int count)
    {
        var anyScheduled = false;
        for (var i = 0; i < count; i++)
        {
            if (deliveries[offset + i].ScheduledNextAttemptAtUtc.HasValue)
            {
                anyScheduled = true;
                break;
            }
        }

        sb.Append("INSERT INTO [").Append(validatedSchema).Append("].[OutboxDeliveries] ")
            .Append("([Id], [OutboxMessageId], [TransportName], [Destination], [RoutingKey], [Status], [AttemptCount]");
        if (anyScheduled)
        {
            sb.Append(", [NextAttemptAtUtc]");
        }

        sb.Append(") SELECT v.[Id], v.[OutboxMessageId], v.[TransportName], v.[Destination], v.[RoutingKey], v.[Status], v.[AttemptCount]");
        if (anyScheduled)
        {
            sb.Append(", COALESCE(v.[NextAttemptAtUtc], SYSUTCDATETIME())");
        }

        sb.Append(" FROM (VALUES ");
        for (var i = 0; i < count; i++)
        {
            if (i > 0)
            {
                sb.Append(',');
            }

            var d = deliveries[offset + i];
            var suffix = i.ToString(CultureInfo.InvariantCulture);
            sb.Append('(').Append(suffix)
                .Append(",@did").Append(suffix)
                .Append(",@omid").Append(suffix)
                .Append(",@tn").Append(suffix)
                .Append(",@dst").Append(suffix)
                .Append(",@rk").Append(suffix)
                .Append(",@st").Append(suffix)
                .Append(",@ac").Append(suffix);

            if (anyScheduled)
            {
                if (d.ScheduledNextAttemptAtUtc.HasValue)
                {
                    sb.Append(",@na").Append(suffix);
                    dp.Add("@na" + suffix, d.ScheduledNextAttemptAtUtc.Value, DbType.DateTime2);
                }
                else
                {
                    sb.Append(",CAST(NULL AS datetime2(7))");
                }
            }

            sb.Append(')');

            dp.Add("@did" + suffix, d.Id, DbType.Guid);
            dp.Add("@omid" + suffix, d.OutboxMessageId, DbType.Guid);
            AddRequiredString(dp, "@tn" + suffix, d.TransportName, DapperSchemaValidation.MaxTransportNameLength, nameof(d.TransportName));
            AddRequiredString(dp, "@dst" + suffix, d.Destination, DapperSchemaValidation.MaxDestinationLength, nameof(d.Destination));
            AddOptionalString(dp, "@rk" + suffix, d.RoutingKey, DapperSchemaValidation.MaxRoutingKeyLength, nameof(d.RoutingKey));
            dp.Add("@st" + suffix, d.Status, DbType.Byte);
            dp.Add("@ac" + suffix, d.AttemptCount, DbType.Int32);
        }

        sb.Append(") AS v([_Ord], [Id], [OutboxMessageId], [TransportName], [Destination], [RoutingKey], [Status], [AttemptCount]");
        if (anyScheduled)
        {
            sb.Append(", [NextAttemptAtUtc]");
        }

        sb.Append(") ORDER BY v.[_Ord];");
    }

    public async Task<bool> BulkInsertBatchAsync(
        DbConnection connection,
        DbTransaction transaction,
        string schema,
        IReadOnlyList<OutboxMessageRecord> messages,
        IReadOnlyList<OutboxDeliveryRecord> deliveries,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        if (connection is not SqlConnection sqlConn || transaction is not SqlTransaction sqlTx || deliveries.Count > 8_192)
        {
            await EnqueueBatchMultiRowAsync(
                connection,
                transaction,
                schema,
                messages,
                deliveries,
                commandTimeout,
                cancellationToken).ConfigureAwait(false);
            return false;
        }

        var validated = RequireValidSchema(schema);
        var timeoutSec = ToTimeoutSeconds(commandTimeout);

        ValidateMessages(messages);
        ValidateDeliveries(deliveries);

        await ExecuteInSavepointAsync(
            connection,
            transaction,
            timeoutSec,
            async () =>
            {
                const SqlBulkCopyOptions bulkOptions = SqlBulkCopyOptions.KeepNulls | SqlBulkCopyOptions.CheckConstraints;

                using (var msgCopy = new SqlBulkCopy(sqlConn, bulkOptions, sqlTx))
                {
                    msgCopy.DestinationTableName = $"[{validated}].[OutboxMessages]";
                    msgCopy.BulkCopyTimeout = timeoutSec;
                    msgCopy.BatchSize = messages.Count;
                    foreach (var col in OutboxMessagesBulkDataReader.Columns)
                    {
                        msgCopy.ColumnMappings.Add(col, col);
                    }

                    using var msgReader = new OutboxMessagesBulkDataReader(messages);
                    await msgCopy.WriteToServerAsync(msgReader, cancellationToken).ConfigureAwait(false);
                }

                var includeNextAttempt = deliveries.Count > 0 && deliveries[0].ScheduledNextAttemptAtUtc.HasValue;
                using (var delCopy = new SqlBulkCopy(sqlConn, bulkOptions, sqlTx))
                {
                    delCopy.DestinationTableName = $"[{validated}].[OutboxDeliveries]";
                    delCopy.BulkCopyTimeout = timeoutSec;
                    delCopy.BatchSize = deliveries.Count;
                    delCopy.ColumnMappings.Add("Id", "Id");
                    delCopy.ColumnMappings.Add("OutboxMessageId", "OutboxMessageId");
                    delCopy.ColumnMappings.Add("TransportName", "TransportName");
                    delCopy.ColumnMappings.Add("Destination", "Destination");
                    delCopy.ColumnMappings.Add("RoutingKey", "RoutingKey");
                    delCopy.ColumnMappings.Add("Status", "Status");
                    delCopy.ColumnMappings.Add("AttemptCount", "AttemptCount");
                    if (includeNextAttempt)
                    {
                        delCopy.ColumnMappings.Add("NextAttemptAtUtc", "NextAttemptAtUtc");
                    }

                    // Batch delivery IDs are generated monotonic under SqlGuid comparison (bytes[10..11]) so SQL Server
                    // assigns clustered IDENTITY Sequence in exact enqueue order without an intermediate Sort operator.
                    delCopy.ColumnOrderHints.Add("Id", SortOrder.Ascending);

                    using var delReader = new OutboxDeliveriesBulkDataReader(deliveries, includeNextAttempt);
                    await delCopy.WriteToServerAsync(delReader, cancellationToken).ConfigureAwait(false);
                }
            },
            cancellationToken).ConfigureAwait(false);
        return true;
    }

    public async Task<IReadOnlyList<ClaimedOutboxDelivery>> ClaimAsync(
        DbConnection connection,
        string schema,
        int batchSize,
        TimeSpan leaseDuration,
        IReadOnlyCollection<string> transportNames,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var validated = RequireValidSchema(schema);
        var timeoutSec = ToTimeoutSeconds(commandTimeout);
        SplitDuration(leaseDuration, out var leaseSec, out var leaseMs);

        var transports = transportNames as IReadOnlyList<string> ?? transportNames.ToArray();
        var paramNames = new string[transports.Count];
        var dp = new DynamicParameters();
        dp.Add("@batch", batchSize, DbType.Int32);
        dp.Add("@leaseSec", leaseSec, DbType.Int32);
        dp.Add("@leaseMs", leaseMs, DbType.Int32);

        for (var i = 0; i < transports.Count; i++)
        {
            var p = string.Create(CultureInfo.InvariantCulture, $"@t{i}");
            paramNames[i] = p;
            AddRequiredString(dp, p, transports[i], DapperSchemaValidation.MaxTransportNameLength, nameof(transportNames));
        }

        var inClause = string.Join(", ", paramNames);
        var sql = $"""
            SET NOCOUNT ON;

            DECLARE @now datetime2(7) = SYSUTCDATETIME();
            DECLARE @leaseUntil datetime2(7) = DATEADD(second, @leaseSec, DATEADD(millisecond, @leaseMs, @now));

            DECLARE @claimed TABLE (
                Id uniqueidentifier NOT NULL,
                LeaseToken uniqueidentifier NOT NULL,
                AttemptCount int NOT NULL,
                TransportName nvarchar(128) NOT NULL,
                Destination nvarchar(512) NOT NULL,
                RoutingKey nvarchar(256) NULL,
                OutboxMessageId uniqueidentifier NOT NULL,
                NextAttemptAtUtc datetime2(7) NOT NULL,
                CreatedAtUtc datetime2(7) NOT NULL,
                Sequence bigint NOT NULL
            );

            WITH c AS (
                SELECT TOP (@batch)
                    d.Id,
                    d.Status,
                    d.LeaseToken,
                    d.LeaseUntilUtc,
                    d.NextAttemptAtUtc,
                    d.CreatedAtUtc,
                    d.Sequence,
                    d.AttemptCount,
                    d.TransportName,
                    d.Destination,
                    d.RoutingKey,
                    d.OutboxMessageId
                FROM [{validated}].[OutboxDeliveries] d WITH (INDEX(IX_OutboxDeliveries_Claim), UPDLOCK, READPAST, ROWLOCK, READCOMMITTEDLOCK)
                WHERE d.Status < 2
                  AND d.NextAttemptAtUtc <= @now
                  AND d.TransportName IN ({inClause})
                ORDER BY d.NextAttemptAtUtc, d.CreatedAtUtc, d.Sequence
            )
            UPDATE c
            SET Status = 1,
                LeaseToken = NEWID(),
                LeaseUntilUtc = @leaseUntil,
                NextAttemptAtUtc = @leaseUntil,
                AttemptCount = AttemptCount + 1
            OUTPUT
                inserted.Id,
                inserted.LeaseToken,
                inserted.AttemptCount,
                inserted.TransportName,
                inserted.Destination,
                inserted.RoutingKey,
                inserted.OutboxMessageId,
                deleted.NextAttemptAtUtc,
                inserted.CreatedAtUtc,
                inserted.Sequence
            INTO @claimed (Id, LeaseToken, AttemptCount, TransportName, Destination, RoutingKey, OutboxMessageId, NextAttemptAtUtc, CreatedAtUtc, Sequence);

            SELECT
                cl.Id,
                cl.LeaseToken,
                cl.AttemptCount,
                cl.TransportName,
                cl.Destination,
                cl.RoutingKey,
                m.MessageId,
                m.MessageType,
                m.SchemaVersion,
                m.ContentType,
                m.Payload,
                m.Headers,
                m.CreatedAtUtc,
                m.CorrelationId,
                m.CausationId,
                m.TraceParent,
                m.TenantId,
                m.PartitionKey
            FROM @claimed cl
            LEFT JOIN [{validated}].[OutboxMessages] m ON m.Id = cl.OutboxMessageId
            ORDER BY cl.NextAttemptAtUtc, cl.CreatedAtUtc, cl.Sequence, cl.Id;
            """;

        var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
        await using (tx.ConfigureAwait(false))
        {
            var rows = await connection.QueryAsync<RawClaimedRow>(new CommandDefinition(
                sql,
                dp,
                tx,
                timeoutSec,
                cancellationToken: cancellationToken)).ConfigureAwait(false);

            var claimed = new List<ClaimedOutboxDelivery>();
            foreach (var row in rows)
            {
                var envelope = BuildEnvelopeOrInvalid(row);
                claimed.Add(new ClaimedOutboxDelivery(
                    row.Id,
                    row.LeaseToken,
                    row.AttemptCount,
                    row.TransportName,
                    row.Destination,
                    row.RoutingKey,
                    envelope));
            }

            await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
            return claimed;
        }
    }

    public async Task<bool> MarkPublishedAsync(
        DbConnection connection,
        string schema,
        Guid deliveryId,
        Guid leaseToken,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var validated = RequireValidSchema(schema);
        var sql = $"""
            UPDATE [{validated}].[OutboxDeliveries]
            SET Status = 2,
                PublishedAtUtc = SYSUTCDATETIME(),
                LeaseToken = NULL,
                LeaseUntilUtc = NULL,
                LastError = NULL
            WHERE Id = @id AND LeaseToken = @leaseToken AND Status = 1;
            """;

        var dp = new DynamicParameters();
        dp.Add("@id", deliveryId, DbType.Guid);
        dp.Add("@leaseToken", leaseToken, DbType.Guid);

        var rows = await connection.ExecuteAsync(new CommandDefinition(
            sql,
            dp,
            commandTimeout: ToTimeoutSeconds(commandTimeout),
            cancellationToken: cancellationToken)).ConfigureAwait(false);
        return rows == 1;
    }

    public async Task<IReadOnlyList<Guid>> MarkPublishedBatchAsync(
        DbConnection connection,
        string schema,
        IReadOnlyList<OutboxLeaseRef> deliveries,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        if (deliveries.Count == 0)
        {
            return [];
        }

        var validated = RequireValidSchema(schema);
        var timeoutSec = ToTimeoutSeconds(commandTimeout);
        List<Guid>? lost = null;

        for (var offset = 0; offset < deliveries.Count; offset += MaxBatchMarkChunkSize)
        {
            var chunkCount = Math.Min(MaxBatchMarkChunkSize, deliveries.Count - offset);
            var bucket = SelectBatchBucket(chunkCount);
            var sql = BuildMarkPublishedBatchSql(validated, bucket);

            var dp = new DynamicParameters();
            for (var i = 0; i < bucket; i++)
            {
                var suffix = i.ToString(CultureInfo.InvariantCulture);
                if (i < chunkCount)
                {
                    var item = deliveries[offset + i];
                    dp.Add("@i" + suffix, item.DeliveryId, DbType.Guid);
                    dp.Add("@t" + suffix, item.LeaseToken, DbType.Guid);
                }
                else
                {
                    dp.Add("@i" + suffix, Guid.Empty, DbType.Guid);
                    dp.Add("@t" + suffix, Guid.Empty, DbType.Guid);
                }
            }

            var updatedIds = await connection.QueryAsync<Guid>(new CommandDefinition(
                sql,
                dp,
                commandTimeout: timeoutSec,
                cancellationToken: cancellationToken)).ConfigureAwait(false);
            var updatedSet = new HashSet<Guid>(updatedIds);

            for (var i = 0; i < chunkCount; i++)
            {
                var deliveryId = deliveries[offset + i].DeliveryId;
                if (!updatedSet.Contains(deliveryId))
                {
                    lost ??= [];
                    lost.Add(deliveryId);
                }
            }
        }

        return lost is null ? [] : lost;
    }

    public async Task<bool> RescheduleAsync(
        DbConnection connection,
        string schema,
        Guid deliveryId,
        Guid leaseToken,
        TimeSpan delay,
        string error,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var validated = RequireValidSchema(schema);
        SplitDuration(delay, out var delaySec, out var delayMs);

        var sql = $"""
            UPDATE [{validated}].[OutboxDeliveries]
            SET Status = 0,
                NextAttemptAtUtc = DATEADD(second, @delaySec, DATEADD(millisecond, @delayMs, SYSUTCDATETIME())),
                LeaseToken = NULL,
                LeaseUntilUtc = NULL,
                LastError = @error
            WHERE Id = @id AND LeaseToken = @leaseToken AND Status = 1;
            """;

        var dp = new DynamicParameters();
        dp.Add("@id", deliveryId, DbType.Guid);
        dp.Add("@leaseToken", leaseToken, DbType.Guid);
        dp.Add("@delaySec", delaySec, DbType.Int32);
        dp.Add("@delayMs", delayMs, DbType.Int32);
        dp.Add("@error", error, DbType.String, size: 4000);

        var rows = await connection.ExecuteAsync(new CommandDefinition(
            sql,
            dp,
            commandTimeout: ToTimeoutSeconds(commandTimeout),
            cancellationToken: cancellationToken)).ConfigureAwait(false);
        return rows == 1;
    }

    public async Task<bool> MarkDeadLetteredAsync(
        DbConnection connection,
        string schema,
        Guid deliveryId,
        Guid leaseToken,
        string error,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var validated = RequireValidSchema(schema);
        var sql = $"""
            UPDATE [{validated}].[OutboxDeliveries]
            SET Status = 3,
                DeadLetteredAtUtc = SYSUTCDATETIME(),
                LeaseToken = NULL,
                LeaseUntilUtc = NULL,
                LastError = @error
            WHERE Id = @id AND LeaseToken = @leaseToken AND Status = 1;
            """;

        var dp = new DynamicParameters();
        dp.Add("@id", deliveryId, DbType.Guid);
        dp.Add("@leaseToken", leaseToken, DbType.Guid);
        dp.Add("@error", error, DbType.String, size: 4000);

        var rows = await connection.ExecuteAsync(new CommandDefinition(
            sql,
            dp,
            commandTimeout: ToTimeoutSeconds(commandTimeout),
            cancellationToken: cancellationToken)).ConfigureAwait(false);
        return rows == 1;
    }

    public async Task<bool> ReleaseLeaseAsync(
        DbConnection connection,
        string schema,
        Guid deliveryId,
        Guid leaseToken,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var validated = RequireValidSchema(schema);
        var sql = $"""
            UPDATE [{validated}].[OutboxDeliveries]
            SET Status = 0,
                AttemptCount = CASE WHEN AttemptCount > 0 THEN AttemptCount - 1 ELSE 0 END,
                NextAttemptAtUtc = SYSUTCDATETIME(),
                LeaseToken = NULL,
                LeaseUntilUtc = NULL
            WHERE Id = @id AND LeaseToken = @leaseToken AND Status = 1;
            """;

        var dp = new DynamicParameters();
        dp.Add("@id", deliveryId, DbType.Guid);
        dp.Add("@leaseToken", leaseToken, DbType.Guid);

        var rows = await connection.ExecuteAsync(new CommandDefinition(
            sql,
            dp,
            commandTimeout: ToTimeoutSeconds(commandTimeout),
            cancellationToken: cancellationToken)).ConfigureAwait(false);
        return rows == 1;
    }

    public async Task<OutboxStatistics> GetStatisticsAsync(
        DbConnection connection,
        string schema,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var validated = RequireValidSchema(schema);
        var sql = $"""
            DECLARE @now datetime2(7) = SYSUTCDATETIME();
            SELECT
                (SELECT COUNT_BIG(*) FROM [{validated}].[OutboxDeliveries] WITH (INDEX(IX_OutboxDeliveries_Cleanup)) WHERE Status = 0) AS PendingCount,
                (SELECT COUNT_BIG(*) FROM [{validated}].[OutboxDeliveries] WITH (INDEX(IX_OutboxDeliveries_Cleanup)) WHERE Status = 1) AS LeasedCount,
                (SELECT COUNT_BIG(*) FROM [{validated}].[OutboxDeliveries] WITH (INDEX(IX_OutboxDeliveries_Cleanup)) WHERE Status = 3) AS DeadLetteredCount,
                (SELECT TOP (1) NextAttemptAtUtc FROM [{validated}].[OutboxDeliveries] WITH (INDEX(IX_OutboxDeliveries_Claim)) WHERE Status < 2 AND Status = 0 AND NextAttemptAtUtc <= @now ORDER BY NextAttemptAtUtc ASC) AS OldestDueUtc,
                @now AS NowUtc;
            """;

        var row = await connection.QuerySingleOrDefaultAsync<RawStatisticsRow>(new CommandDefinition(
            sql,
            commandTimeout: ToTimeoutSeconds(commandTimeout),
            cancellationToken: cancellationToken)).ConfigureAwait(false);

        if (row is null)
        {
            return new OutboxStatistics(0, 0, 0, null);
        }

        TimeSpan? oldestAge = null;
        if (row.OldestDueUtc.HasValue)
        {
            var oldest = DapperEnvelopeMapper.EnsureUtc(row.OldestDueUtc.Value);
            var now = DapperEnvelopeMapper.EnsureUtc(row.NowUtc);
            oldestAge = now > oldest ? now - oldest : TimeSpan.Zero;
        }

        return new OutboxStatistics(row.PendingCount, row.LeasedCount, row.DeadLetteredCount, oldestAge);
    }

    public async Task<IReadOnlyList<OutboxDeadLetteredDelivery>> GetDeadLetteredAsync(
        DbConnection connection,
        string schema,
        int maxCount,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var validated = RequireValidSchema(schema);
        var sql = $"""
            SELECT TOP (@maxCount)
                d.Id,
                m.MessageId,
                m.MessageType,
                m.SchemaVersion,
                d.TransportName,
                d.Destination,
                d.AttemptCount,
                d.DeadLetteredAtUtc,
                d.LastError
            FROM [{validated}].[OutboxDeliveries] d WITH (INDEX(IX_OutboxDeliveries_Cleanup))
            INNER JOIN [{validated}].[OutboxMessages] m ON m.Id = d.OutboxMessageId
            WHERE d.Status = 3
            ORDER BY d.DeadLetteredAtUtc ASC, d.CreatedAtUtc ASC, d.Id ASC;
            """;

        var dp = new DynamicParameters();
        dp.Add("@maxCount", maxCount, DbType.Int32);

        var rows = await connection.QueryAsync<RawDeadLetteredRow>(new CommandDefinition(
            sql,
            dp,
            commandTimeout: ToTimeoutSeconds(commandTimeout),
            cancellationToken: cancellationToken)).ConfigureAwait(false);

        var results = new List<OutboxDeadLetteredDelivery>();
        foreach (var row in rows)
        {
            results.Add(new OutboxDeadLetteredDelivery(
                row.Id,
                row.MessageId,
                row.MessageType,
                row.SchemaVersion,
                row.TransportName,
                row.Destination,
                row.AttemptCount,
                row.DeadLetteredAtUtc.HasValue ? DapperEnvelopeMapper.EnsureUtc(row.DeadLetteredAtUtc.Value) : null,
                row.LastError));
        }

        return results;
    }

    public async Task<int> ReplayAsync(
        DbConnection connection,
        string schema,
        IReadOnlyCollection<Guid> deliveryIds,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        if (deliveryIds.Count == 0)
        {
            return 0;
        }

        var validated = RequireValidSchema(schema);
        var distinct = deliveryIds as IReadOnlyList<Guid> ?? deliveryIds.ToArray();
        var dp = new DynamicParameters();

        var paramNames = new string[distinct.Count];
        for (var i = 0; i < distinct.Count; i++)
        {
            var p = string.Create(CultureInfo.InvariantCulture, $"@p{i}");
            paramNames[i] = p;
            dp.Add(p, distinct[i], DbType.Guid);
        }

        var sql = $"""
            UPDATE [{validated}].[OutboxDeliveries]
            SET Status = 0,
                AttemptCount = 0,
                NextAttemptAtUtc = SYSUTCDATETIME(),
                LeaseToken = NULL,
                LeaseUntilUtc = NULL,
                DeadLetteredAtUtc = NULL,
                LastError = NULL
            WHERE Id IN ({string.Join(", ", paramNames)}) AND Status = 3;
            """;

        return await connection.ExecuteAsync(new CommandDefinition(
            sql,
            dp,
            commandTimeout: ToTimeoutSeconds(commandTimeout),
            cancellationToken: cancellationToken)).ConfigureAwait(false);
    }

    public async Task<bool> CancelScheduledAsync(
        DbConnection connection,
        string schema,
        string messageId,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        if (messageId.Length > 128)
        {
            return false;
        }

        var validated = RequireValidSchema(schema);
        var sql = $"""
            DELETE m
            FROM [{validated}].[OutboxMessages] m
            WHERE m.MessageId = @id
              AND NOT EXISTS (
                  SELECT 1
                  FROM [{validated}].[OutboxDeliveries] d WITH (UPDLOCK, HOLDLOCK)
                  WHERE d.OutboxMessageId = m.Id
                    AND d.Status <> 0
              );
            """;

        var dp = new DynamicParameters();
        dp.Add("@id", messageId, DbType.String, size: 128);

        var rows = await connection.ExecuteAsync(new CommandDefinition(
            sql,
            dp,
            commandTimeout: ToTimeoutSeconds(commandTimeout),
            cancellationToken: cancellationToken)).ConfigureAwait(false);
        return rows > 0;
    }

    public async Task<int> DeletePublishedOutboxOlderThanAsync(
        DbConnection connection,
        string schema,
        TimeSpan age,
        int batchSize,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var validated = RequireValidSchema(schema);
        SplitDuration(age, out var ageSec, out var ageMs);
        var sql = BuildDeletePublishedOutboxSql(validated);

        return await ExecuteCleanupDeleteAsync(connection, sql, batchSize, ageSec, ageMs, commandTimeout, cancellationToken)
            .ConfigureAwait(false);
    }

    internal static string BuildDeletePublishedOutboxSql(string validatedSchema)
    {
        var validated = RequireValidSchema(validatedSchema);
        return $"""
            DECLARE @cutoff datetime2(7) = DATEADD(second, -@ageSec, DATEADD(millisecond, -@ageMs, SYSUTCDATETIME()));

            SET NOCOUNT ON;
            DECLARE @candidates TABLE (Id uniqueidentifier NOT NULL PRIMARY KEY);
            INSERT @candidates (Id)
            SELECT TOP (@batch) m.Id
            FROM [{validated}].[OutboxMessages] m
            WHERE EXISTS (
                SELECT 1
                FROM [{validated}].[OutboxDeliveries] d
                WHERE d.OutboxMessageId = m.Id
            )
            AND NOT EXISTS (
                SELECT 1
                FROM [{validated}].[OutboxDeliveries] d
                WHERE d.OutboxMessageId = m.Id
                  AND (d.Status <> 2 OR d.PublishedAtUtc IS NULL OR d.PublishedAtUtc >= @cutoff)
            )
            ORDER BY m.CreatedAtUtc;
            SET NOCOUNT OFF;

            DELETE m
            FROM [{validated}].[OutboxMessages] m
            INNER JOIN @candidates c ON c.Id = m.Id
            WHERE NOT EXISTS (
                SELECT 1
                FROM [{validated}].[OutboxDeliveries] d
                WHERE d.OutboxMessageId = m.Id
                  AND (d.Status <> 2 OR d.PublishedAtUtc IS NULL OR d.PublishedAtUtc >= @cutoff)
            );
            """;
    }

    public async Task<int> DeleteProcessedInboxOlderThanAsync(
        DbConnection connection,
        string schema,
        TimeSpan age,
        int batchSize,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var validated = RequireValidSchema(schema);
        SplitDuration(age, out var ageSec, out var ageMs);
        var sql = $"""
            DECLARE @cutoff datetime2(7) = DATEADD(second, -@ageSec, DATEADD(millisecond, -@ageMs, SYSUTCDATETIME()));

            ;WITH targets AS (
                SELECT TOP (@batch) ConsumerName, TransportName, MessageId
                FROM [{validated}].[InboxMessages]
                WHERE ProcessedAtUtc < @cutoff
                ORDER BY ProcessedAtUtc
            )
            DELETE i
            FROM [{validated}].[InboxMessages] i
            INNER JOIN targets t
                ON t.ConsumerName = i.ConsumerName
               AND t.TransportName = i.TransportName
               AND t.MessageId = i.MessageId;
            """;

        return await ExecuteCleanupDeleteAsync(connection, sql, batchSize, ageSec, ageMs, commandTimeout, cancellationToken)
            .ConfigureAwait(false);
    }

    public async Task<int> DeleteCompletedSagasOlderThanAsync(
        DbConnection connection,
        string schema,
        TimeSpan age,
        int batchSize,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var validated = RequireValidSchema(schema);
        SplitDuration(age, out var ageSec, out var ageMs);
        var sql = $"""
            DECLARE @cutoff datetime2(7) = DATEADD(second, -@ageSec, DATEADD(millisecond, -@ageMs, SYSUTCDATETIME()));

            ;WITH targets AS (
                SELECT TOP (@batch) SagaName, CorrelationId
                FROM [{validated}].[SagaStates]
                WHERE CompletedAtUtc IS NOT NULL
                  AND CompletedAtUtc < @cutoff
                ORDER BY CompletedAtUtc
            )
            DELETE s
            FROM [{validated}].[SagaStates] s
            INNER JOIN targets t
                ON t.SagaName = s.SagaName
               AND t.CorrelationId = s.CorrelationId;
            """;

        return await ExecuteCleanupDeleteAsync(connection, sql, batchSize, ageSec, ageMs, commandTimeout, cancellationToken)
            .ConfigureAwait(false);
    }

    public async Task<bool> ExistsInboxAsync(
        DbConnection connection,
        DbTransaction? transaction,
        string schema,
        string consumerName,
        string transportName,
        string messageId,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var validated = RequireValidSchema(schema);
        var sql = $"""
            SELECT TOP (1) 1
            FROM [{validated}].[InboxMessages]
            WHERE [ConsumerName] = @consumerName
              AND [TransportName] = @transportName
              AND [MessageId] = @messageId;
            """;

        var dp = new DynamicParameters();
        AddRequiredString(dp, "@consumerName", consumerName, DapperSchemaValidation.MaxConsumerNameLength, nameof(consumerName));
        AddRequiredString(dp, "@transportName", transportName, DapperSchemaValidation.MaxTransportNameLength, nameof(transportName));
        AddRequiredString(dp, "@messageId", messageId, DapperSchemaValidation.MaxMessageIdLength, nameof(messageId));

        var scalar = await connection.ExecuteScalarAsync<int?>(new CommandDefinition(
            sql,
            dp,
            transaction,
            ToTimeoutSeconds(commandTimeout),
            cancellationToken: cancellationToken)).ConfigureAwait(false);
        return scalar.HasValue;
    }

    public async Task<bool> TryInsertInboxFirstAsync(
        DbConnection connection,
        DbTransaction transaction,
        string schema,
        InboxInsertRecord record,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var validated = RequireValidSchema(schema);
        var sql = $"""
            INSERT INTO [{validated}].[InboxMessages] ([ConsumerName], [TransportName], [MessageId], [MessageType], [ProcessedAtUtc])
            OUTPUT 1
            SELECT @consumerName, @transportName, @messageId, @messageType, @processedAtUtc
            WHERE NOT EXISTS (
                SELECT 1
                FROM [{validated}].[InboxMessages]
                WHERE [ConsumerName] = @consumerName
                  AND [TransportName] = @transportName
                  AND [MessageId] = @messageId
            );
            """;

        var dp = new DynamicParameters();
        AddRequiredString(dp, "@consumerName", record.ConsumerName, DapperSchemaValidation.MaxConsumerNameLength, nameof(record.ConsumerName));
        AddRequiredString(dp, "@transportName", record.TransportName, DapperSchemaValidation.MaxTransportNameLength, nameof(record.TransportName));
        AddRequiredString(dp, "@messageId", record.MessageId, DapperSchemaValidation.MaxMessageIdLength, nameof(record.MessageId));
        AddRequiredString(dp, "@messageType", record.MessageType, DapperSchemaValidation.MaxMessageTypeLength, nameof(record.MessageType));
        dp.Add("@processedAtUtc", record.ProcessedAtUtc, DbType.DateTime2);

        try
        {
            var scalar = await connection.ExecuteScalarAsync<int?>(new CommandDefinition(
                sql,
                dp,
                transaction,
                ToTimeoutSeconds(commandTimeout),
                cancellationToken: cancellationToken)).ConfigureAwait(false);
            return scalar.HasValue;
        }
        catch (SqlException ex) when (IsConstraintViolation(ex, "PK_InboxMessages"))
        {
            return false;
        }
    }

    public async Task<RawSagaRow?> LoadSagaAsync(
        DbConnection connection,
        DbTransaction? transaction,
        string schema,
        string sagaName,
        string correlationId,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var validated = RequireValidSchema(schema);
        var sql = $"""
            SELECT [CurrentState], [Data], [CompletedAtUtc], [Version], [TenantId]
            FROM [{validated}].[SagaStates]
            WHERE [SagaName] = @sagaName AND [CorrelationId] = @correlationId;
            """;

        var dp = new DynamicParameters();
        AddRequiredString(dp, "@sagaName", sagaName, DapperSchemaValidation.MaxSagaNameLength, nameof(sagaName));
        AddRequiredString(dp, "@correlationId", correlationId, DapperSchemaValidation.MaxCorrelationIdLength, nameof(correlationId));

        return await connection.QuerySingleOrDefaultAsync<RawSagaRow>(new CommandDefinition(
            sql,
            dp,
            transaction,
            ToTimeoutSeconds(commandTimeout),
            cancellationToken: cancellationToken)).ConfigureAwait(false);
    }

    public async Task InsertSagaAsync(
        DbConnection connection,
        DbTransaction? transaction,
        string schema,
        RawSagaInsertRecord record,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var validated = RequireValidSchema(schema);
        var sql = $"""
            INSERT INTO [{validated}].[SagaStates]
                ([SagaName], [CorrelationId], [TenantId], [CurrentState], [Data], [CreatedAtUtc], [UpdatedAtUtc], [CompletedAtUtc])
            VALUES
                (@sagaName, @correlationId, @tenantId, @currentState, @data, @utcNow, @utcNow, @completedAtUtc);
            """;

        var dp = new DynamicParameters();
        AddRequiredString(dp, "@sagaName", record.SagaName, DapperSchemaValidation.MaxSagaNameLength, nameof(record.SagaName));
        AddRequiredString(dp, "@correlationId", record.CorrelationId, DapperSchemaValidation.MaxCorrelationIdLength, nameof(record.CorrelationId));
        AddOptionalString(dp, "@tenantId", record.TenantId, DapperSchemaValidation.MaxTenantIdLength, nameof(record.TenantId));
        AddRequiredString(dp, "@currentState", record.CurrentState, DapperSchemaValidation.MaxSagaStateLength, nameof(record.CurrentState));
        dp.Add("@data", record.DataJson, DbType.String, size: -1);
        dp.Add("@utcNow", record.UtcNow, DbType.DateTime2);
        dp.Add("@completedAtUtc", record.CompletedAtUtc, DbType.DateTime2);

        try
        {
            await connection.ExecuteAsync(new CommandDefinition(
                sql,
                dp,
                transaction,
                ToTimeoutSeconds(commandTimeout),
                cancellationToken: cancellationToken)).ConfigureAwait(false);
        }
        catch (SqlException ex) when (IsConstraintViolation(ex, "PK_SagaStates"))
        {
            throw new SagaConcurrencyException($"Saga '{record.SagaName}' already exists for the specified correlation ID.", ex);
        }
    }

    public async Task<SagaUpdateOutcome> UpdateSagaAsync(
        DbConnection connection,
        DbTransaction? transaction,
        string schema,
        RawSagaUpdateRecord record,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var validated = RequireValidSchema(schema);
        var sql = $"""
            DECLARE @existingTenant nvarchar(128);
            DECLARE @found bit = 0;

            SELECT @existingTenant = [TenantId], @found = 1
            FROM [{validated}].[SagaStates] WITH (UPDLOCK, ROWLOCK)
            WHERE [SagaName] = @sagaName AND [CorrelationId] = @correlationId;

            IF @found = 0
            BEGIN
                SELECT 2;
                RETURN;
            END;

            IF ((@existingTenant IS NULL AND @tenantId IS NOT NULL)
                OR (@existingTenant IS NOT NULL AND @tenantId IS NULL)
                OR (@existingTenant IS NOT NULL AND @tenantId IS NOT NULL AND CAST(@existingTenant AS varbinary(512)) <> CAST(@tenantId AS varbinary(512))))
            BEGIN
                SELECT 1;
                RETURN;
            END;

            UPDATE [{validated}].[SagaStates]
            SET [CurrentState] = @currentState,
                [Data] = @data,
                [CompletedAtUtc] = @completedAtUtc,
                [UpdatedAtUtc] = @utcNow
            WHERE [SagaName] = @sagaName
              AND [CorrelationId] = @correlationId
              AND DATALENGTH(@expectedVersion) = 8
              AND [Version] = @expectedVersion;

            IF @@ROWCOUNT = 0
            BEGIN
                SELECT 2;
                RETURN;
            END;

            SELECT 0;
            """;

        var dp = new DynamicParameters();
        AddRequiredString(dp, "@sagaName", record.SagaName, DapperSchemaValidation.MaxSagaNameLength, nameof(record.SagaName));
        AddRequiredString(dp, "@correlationId", record.CorrelationId, DapperSchemaValidation.MaxCorrelationIdLength, nameof(record.CorrelationId));
        AddOptionalString(dp, "@tenantId", record.TenantId, DapperSchemaValidation.MaxTenantIdLength, nameof(record.TenantId));
        AddRequiredString(dp, "@currentState", record.CurrentState, DapperSchemaValidation.MaxSagaStateLength, nameof(record.CurrentState));
        dp.Add("@data", record.DataJson, DbType.String, size: -1);
        dp.Add("@completedAtUtc", record.CompletedAtUtc, DbType.DateTime2);
        dp.Add("@utcNow", record.UtcNow, DbType.DateTime2);
        dp.Add("@expectedVersion", record.ExpectedVersion, DbType.Binary, size: record.ExpectedVersion.Length > 8000 ? -1 : Math.Max(8, record.ExpectedVersion.Length));

        var code = await connection.ExecuteScalarAsync<int>(new CommandDefinition(
            sql,
            dp,
            transaction,
            ToTimeoutSeconds(commandTimeout),
            cancellationToken: cancellationToken)).ConfigureAwait(false);

        return code switch
        {
            0 => SagaUpdateOutcome.Updated,
            1 => SagaUpdateOutcome.TenantMismatch,
            _ => SagaUpdateOutcome.ConcurrencyConflict,
        };
    }

    private static async Task ExecuteInSavepointAsync(
        DbConnection connection,
        DbTransaction transaction,
        int timeoutSec,
        Func<Task> action,
        CancellationToken cancellationToken)
    {
        var savepointName = DapperGuidGenerator.CreateSavepointName();
        var savepointCreated = false;
        var saveSql = $"SAVE TRANSACTION {savepointName};";

        await connection.ExecuteAsync(new CommandDefinition(
            saveSql,
            transaction: transaction,
            commandTimeout: timeoutSec,
            cancellationToken: cancellationToken)).ConfigureAwait(false);
        savepointCreated = true;

        try
        {
            await action().ConfigureAwait(false);
        }
        catch
        {
            if (savepointCreated)
            {
                await TryRollbackSavepointAsync(connection, transaction, savepointName, timeoutSec).ConfigureAwait(false);
            }
            throw;
        }
    }

    private static async Task TryRollbackSavepointAsync(
        DbConnection connection,
        DbTransaction transaction,
        string savepointName,
        int timeoutSec)
    {
        var rollbackSql = $"""
            IF @@TRANCOUNT > 0 AND XACT_STATE() = 1
                ROLLBACK TRANSACTION {savepointName};
            """;

        try
        {
            await connection.ExecuteAsync(new CommandDefinition(
                rollbackSql,
                transaction: transaction,
                commandTimeout: timeoutSec,
                cancellationToken: CancellationToken.None)).ConfigureAwait(false);
        }
        catch (SqlException ex) when (ex.Number is 6401 or 3708)
        {
            // Savepoint was not created on SQL Server (e.g., pre-send cancellation before SAVE TRANSACTION executed);
            // let the original enqueue exception propagate without masking it.
        }
        catch
        {
            // Best-effort savepoint rollback; let the original enqueue exception propagate.
        }
    }

    private static async Task<int> ExecuteCleanupDeleteAsync(
        DbConnection connection,
        string sql,
        int batchSize,
        int ageSec,
        int ageMs,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var dp = new DynamicParameters();
        dp.Add("@batch", batchSize, DbType.Int32);
        dp.Add("@ageSec", ageSec, DbType.Int32);
        dp.Add("@ageMs", ageMs, DbType.Int32);

        return await connection.ExecuteAsync(new CommandDefinition(
            sql,
            dp,
            commandTimeout: ToTimeoutSeconds(commandTimeout),
            cancellationToken: cancellationToken)).ConfigureAwait(false);
    }

    private static DynamicParameters BuildMessageParameters(OutboxMessageRecord message)
    {
        var dp = new DynamicParameters();
        dp.Add("@Id", message.Id, DbType.Guid);
        AddRequiredString(dp, "@MessageId", message.MessageId, DapperSchemaValidation.MaxMessageIdLength, nameof(message.MessageId));
        AddRequiredString(dp, "@MessageType", message.MessageType, DapperSchemaValidation.MaxMessageTypeLength, nameof(message.MessageType));
        dp.Add("@SchemaVersion", message.SchemaVersion, DbType.Int32);
        AddRequiredString(dp, "@ContentType", message.ContentType, DapperSchemaValidation.MaxContentTypeLength, nameof(message.ContentType));
        dp.Add("@Payload", message.PayloadText, DbType.String, size: -1);
        dp.Add("@Headers", message.HeadersJson, DbType.String, size: -1);
        dp.Add("@CreatedAtUtc", message.CreatedAtUtc, DbType.DateTime2);
        AddOptionalString(dp, "@CorrelationId", message.CorrelationId, DapperSchemaValidation.MaxCorrelationIdLength, nameof(message.CorrelationId));
        AddOptionalString(dp, "@CausationId", message.CausationId, DapperSchemaValidation.MaxCausationIdLength, nameof(message.CausationId));
        AddOptionalString(dp, "@TraceParent", message.TraceParent, DapperSchemaValidation.MaxTraceParentLength, nameof(message.TraceParent));
        AddOptionalString(dp, "@TenantId", message.TenantId, DapperSchemaValidation.MaxTenantIdLength, nameof(message.TenantId));
        AddOptionalString(dp, "@PartitionKey", message.PartitionKey, DapperSchemaValidation.MaxPartitionKeyLength, nameof(message.PartitionKey));
        return dp;
    }

    private static void AddIndexedMessageParameters(DynamicParameters dp, string suffix, OutboxMessageRecord message)
    {
        dp.Add("@id" + suffix, message.Id, DbType.Guid);
        dp.Add("@mid" + suffix, message.MessageId, DbType.String, size: DapperSchemaValidation.MaxMessageIdLength);
        dp.Add("@mty" + suffix, message.MessageType, DbType.String, size: DapperSchemaValidation.MaxMessageTypeLength);
        dp.Add("@sv" + suffix, message.SchemaVersion, DbType.Int32);
        dp.Add("@ct" + suffix, message.ContentType, DbType.String, size: DapperSchemaValidation.MaxContentTypeLength);
        dp.Add("@pl" + suffix, message.PayloadText, DbType.String, size: -1);
        dp.Add("@hd" + suffix, message.HeadersJson, DbType.String, size: -1);
        dp.Add("@ca" + suffix, message.CreatedAtUtc, DbType.DateTime2);
        dp.Add("@cid" + suffix, message.CorrelationId, DbType.String, size: DapperSchemaValidation.MaxCorrelationIdLength);
        dp.Add("@cau" + suffix, message.CausationId, DbType.String, size: DapperSchemaValidation.MaxCausationIdLength);
        dp.Add("@tp" + suffix, message.TraceParent, DbType.String, size: DapperSchemaValidation.MaxTraceParentLength);
        dp.Add("@tid" + suffix, message.TenantId, DbType.String, size: DapperSchemaValidation.MaxTenantIdLength);
        dp.Add("@pk" + suffix, message.PartitionKey, DbType.String, size: DapperSchemaValidation.MaxPartitionKeyLength);
    }

    private static void ValidateMessages(IReadOnlyList<OutboxMessageRecord> messages)
    {
        for (var i = 0; i < messages.Count; i++)
        {
            var m = messages[i];
            DapperSchemaValidation.ValidateRequiredMaxLength(m.MessageId, DapperSchemaValidation.MaxMessageIdLength, nameof(m.MessageId));
            DapperSchemaValidation.ValidateRequiredMaxLength(m.MessageType, DapperSchemaValidation.MaxMessageTypeLength, nameof(m.MessageType));
            DapperSchemaValidation.ValidateRequiredMaxLength(m.ContentType, DapperSchemaValidation.MaxContentTypeLength, nameof(m.ContentType));
            DapperSchemaValidation.ValidateOptionalMaxLength(m.CorrelationId, DapperSchemaValidation.MaxCorrelationIdLength, nameof(m.CorrelationId));
            DapperSchemaValidation.ValidateOptionalMaxLength(m.CausationId, DapperSchemaValidation.MaxCausationIdLength, nameof(m.CausationId));
            DapperSchemaValidation.ValidateOptionalMaxLength(m.TraceParent, DapperSchemaValidation.MaxTraceParentLength, nameof(m.TraceParent));
            DapperSchemaValidation.ValidateOptionalMaxLength(m.TenantId, DapperSchemaValidation.MaxTenantIdLength, nameof(m.TenantId));
            DapperSchemaValidation.ValidateOptionalMaxLength(m.PartitionKey, DapperSchemaValidation.MaxPartitionKeyLength, nameof(m.PartitionKey));
        }
    }

    private static void ValidateDeliveries(IReadOnlyList<OutboxDeliveryRecord> deliveries)
    {
        for (var i = 0; i < deliveries.Count; i++)
        {
            var d = deliveries[i];
            DapperSchemaValidation.ValidateRequiredMaxLength(d.TransportName, DapperSchemaValidation.MaxTransportNameLength, nameof(d.TransportName));
            DapperSchemaValidation.ValidateRequiredMaxLength(d.Destination, DapperSchemaValidation.MaxDestinationLength, nameof(d.Destination));
            DapperSchemaValidation.ValidateOptionalMaxLength(d.RoutingKey, DapperSchemaValidation.MaxRoutingKeyLength, nameof(d.RoutingKey));
        }
    }

    private static void AddRequiredString(DynamicParameters dp, string name, string value, int maxLength, string paramName)
    {
        DapperSchemaValidation.ValidateRequiredMaxLength(value, maxLength, paramName);
        dp.Add(name, value, DbType.String, size: maxLength);
    }

    private static void AddOptionalString(DynamicParameters dp, string name, string? value, int maxLength, string paramName)
    {
        DapperSchemaValidation.ValidateOptionalMaxLength(value, maxLength, paramName);
        dp.Add(name, value, DbType.String, size: maxLength);
    }

    private static string BuildMarkPublishedBatchSql(string schema, int rowCount)
    {
        var sb = new StringBuilder(rowCount * 16 + 256);
        sb.Append("UPDATE d SET Status = 2, PublishedAtUtc = SYSUTCDATETIME(), LeaseToken = NULL, LeaseUntilUtc = NULL, LastError = NULL ");
        sb.Append("OUTPUT inserted.Id FROM [").Append(schema).Append("].[OutboxDeliveries] d WITH (ROWLOCK) JOIN (VALUES ");
        for (var i = 0; i < rowCount; i++)
        {
            if (i > 0)
            {
                sb.Append(',');
            }

            var idx = i.ToString(CultureInfo.InvariantCulture);
            sb.Append("(@i").Append(idx).Append(",@t").Append(idx).Append(')');
        }

        sb.Append(") v(Id, LeaseToken) ON d.Id = v.Id AND d.LeaseToken = v.LeaseToken ");
        sb.Append("WHERE d.Status = 1 AND v.Id <> '00000000-0000-0000-0000-000000000000';");
        return sb.ToString();
    }

    private static int SelectBatchBucket(int count)
    {
        foreach (var bucket in BatchMarkBuckets)
        {
            if (count <= bucket)
            {
                return bucket;
            }
        }

        return MaxBatchMarkChunkSize;
    }

    private static bool IsConstraintViolation(SqlException ex, string constraintName)
    {
        if (ex.Number is SqlUniqueViolationNumber or SqlUniqueIndexNumber
            && ex.Message.Contains(constraintName, StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        foreach (SqlError err in ex.Errors)
        {
            if (err.Number is SqlUniqueViolationNumber or SqlUniqueIndexNumber
                && err.Message.Contains(constraintName, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static MessageEnvelope BuildEnvelopeOrInvalid(RawClaimedRow row)
    {
        if (row.MessageId is null
            || row.MessageType is null
            || row.SchemaVersion is null
            || row.ContentType is null
            || row.Payload is null
            || row.Headers is null
            || row.CreatedAtUtc is null)
        {
            return CreateInvalidEnvelopeSentinel();
        }

        if (!TryParseHeaders(row.Headers, out var headers))
        {
            return CreateInvalidEnvelopeSentinel();
        }

        return new MessageEnvelope(
            MessageId: row.MessageId,
            MessageType: row.MessageType,
            SchemaVersion: row.SchemaVersion.Value,
            ContentType: row.ContentType,
            CreatedAtUtc: DapperEnvelopeMapper.EnsureUtcOffset(row.CreatedAtUtc.Value),
            CorrelationId: row.CorrelationId,
            CausationId: row.CausationId,
            TraceParent: row.TraceParent,
            TenantId: row.TenantId,
            PartitionKey: row.PartitionKey,
            Headers: headers,
            Body: DapperEnvelopeMapper.DecodePayload(row.Payload));
    }

    private static bool TryParseHeaders(string headersJson, out IReadOnlyDictionary<string, string> headers)
    {
        if (string.IsNullOrWhiteSpace(headersJson) || string.Equals(headersJson, "{}", StringComparison.Ordinal))
        {
            headers = EmptyHeaders;
            return true;
        }

        try
        {
            using var doc = JsonDocument.Parse(headersJson);
            if (doc.RootElement.ValueKind != JsonValueKind.Object)
            {
                headers = EmptyHeaders;
                return false;
            }

            var dict = new Dictionary<string, string>(StringComparer.Ordinal);
            foreach (var prop in doc.RootElement.EnumerateObject())
            {
                if (prop.Value.ValueKind != JsonValueKind.String)
                {
                    headers = EmptyHeaders;
                    return false;
                }

                dict[prop.Name] = prop.Value.GetString()!;
            }

            headers = dict.ToFrozenDictionary(StringComparer.Ordinal);
            return true;
        }
        catch (JsonException)
        {
            headers = EmptyHeaders;
            return false;
        }
    }

    private static MessageEnvelope CreateInvalidEnvelopeSentinel() =>
        new(
            MessageId: string.Empty,
            MessageType: string.Empty,
            SchemaVersion: 0,
            ContentType: string.Empty,
            CreatedAtUtc: DateTimeOffset.UnixEpoch,
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: EmptyHeaders,
            Body: ReadOnlyMemory<byte>.Empty);

    private static void SplitDuration(TimeSpan duration, out int wholeSeconds, out int remainingMilliseconds)
    {
        var totalMs = (long)Math.Ceiling(duration.TotalMilliseconds);
        if (totalMs <= 0)
        {
            wholeSeconds = 0;
            remainingMilliseconds = 0;
            return;
        }

        var sec = totalMs / 1000L;
        if (sec > int.MaxValue)
        {
            throw new ArgumentOutOfRangeException(nameof(duration), "Duration exceeds supported SQL Server DATEADD range.");
        }

        wholeSeconds = (int)sec;
        remainingMilliseconds = (int)(totalMs % 1000L);
    }

    private static int ToTimeoutSeconds(TimeSpan timeout) =>
        Math.Max(1, (int)Math.Ceiling(timeout.TotalSeconds));

    private static string LoadEmbeddedScript(string resourceName)
    {
        using var stream = typeof(SqlServerDapperPersistenceProvider).Assembly.GetManifestResourceStream(resourceName)
            ?? throw new InvalidOperationException($"Embedded SQL script '{resourceName}' was not found.");
        using var reader = new StreamReader(stream, Encoding.UTF8);
        return reader.ReadToEnd();
    }

    private sealed class StartupSchemaRow
    {
        public int SchemaExists { get; set; }
        public int HasOutboxMessages { get; set; }
        public int HasOutboxDeliveries { get; set; }
        public int HasInboxMessages { get; set; }
        public int HasSagaStates { get; set; }
        public int HasSequenceColumn { get; set; }
        public int HasClaimIndex { get; set; }
        public int HasMessageIdIndex { get; set; }
    }

    private sealed class RawClaimedRow
    {
        public Guid Id { get; set; }
        public Guid LeaseToken { get; set; }
        public int AttemptCount { get; set; }
        public string TransportName { get; set; } = string.Empty;
        public string Destination { get; set; } = string.Empty;
        public string? RoutingKey { get; set; }
        public string? MessageId { get; set; }
        public string? MessageType { get; set; }
        public int? SchemaVersion { get; set; }
        public string? ContentType { get; set; }
        public string? Payload { get; set; }
        public string? Headers { get; set; }
        public DateTime? CreatedAtUtc { get; set; }
        public string? CorrelationId { get; set; }
        public string? CausationId { get; set; }
        public string? TraceParent { get; set; }
        public string? TenantId { get; set; }
        public string? PartitionKey { get; set; }
    }

    private sealed class RawStatisticsRow
    {
        public long PendingCount { get; set; }
        public long LeasedCount { get; set; }
        public long DeadLetteredCount { get; set; }
        public DateTime? OldestDueUtc { get; set; }
        public DateTime NowUtc { get; set; }
    }

    private sealed class RawDeadLetteredRow
    {
        public Guid Id { get; set; }
        public string MessageId { get; set; } = string.Empty;
        public string MessageType { get; set; } = string.Empty;
        public int SchemaVersion { get; set; }
        public string TransportName { get; set; } = string.Empty;
        public string Destination { get; set; } = string.Empty;
        public int AttemptCount { get; set; }
        public DateTime? DeadLetteredAtUtc { get; set; }
        public string? LastError { get; set; }
    }
}
