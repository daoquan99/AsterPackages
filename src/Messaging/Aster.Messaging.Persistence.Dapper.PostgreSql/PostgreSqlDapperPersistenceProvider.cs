using System.Collections.Frozen;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Aster.Messaging.Sagas;
using Dapper;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using NpgsqlTypes;

namespace Aster.Messaging.Persistence.Dapper.PostgreSql;

internal sealed partial class PostgreSqlDapperPersistenceProvider : IDapperPersistenceProvider
{
    internal const string ProviderNameValue = "PostgreSql";
    private const int MaxIdentifierBytes = 63;
    private const string DeadlockSqlState = "40P01";
    private const string SerializationFailureSqlState = "40001";
    private const string UniqueViolationSqlState = "23505";
    private const int MaxBatchMarkChunkSize = 500;
    private const int EnqueueMessagesChunkSize = 500;
    private const int EnqueueDeliveriesChunkSize = 500;
    private const string InitialScriptName = "0001_InitialSchema.sql";
    private const string InitialScriptResourceName = "Aster.Messaging.Persistence.Dapper.PostgreSql.Scripts.0001_InitialSchema.sql";

    private static readonly string[] Suffixes = BuildSuffixes(EnqueueDeliveriesChunkSize);
    private static readonly string[] IdParamNames = BuildPrefixedNames("@id", EnqueueMessagesChunkSize);
    private static readonly string[] MidParamNames = BuildPrefixedNames("@mid", EnqueueMessagesChunkSize);
    private static readonly string[] MtyParamNames = BuildPrefixedNames("@mty", EnqueueMessagesChunkSize);
    private static readonly string[] SvParamNames = BuildPrefixedNames("@sv", EnqueueMessagesChunkSize);
    private static readonly string[] CtParamNames = BuildPrefixedNames("@ct", EnqueueMessagesChunkSize);
    private static readonly string[] PlParamNames = BuildPrefixedNames("@pl", EnqueueMessagesChunkSize);
    private static readonly string[] HdParamNames = BuildPrefixedNames("@hd", EnqueueMessagesChunkSize);
    private static readonly string[] CaParamNames = BuildPrefixedNames("@ca", EnqueueMessagesChunkSize);
    private static readonly string[] CidParamNames = BuildPrefixedNames("@cid", EnqueueMessagesChunkSize);
    private static readonly string[] CauParamNames = BuildPrefixedNames("@cau", EnqueueMessagesChunkSize);
    private static readonly string[] TpParamNames = BuildPrefixedNames("@tp", EnqueueMessagesChunkSize);
    private static readonly string[] TidParamNames = BuildPrefixedNames("@tid", EnqueueMessagesChunkSize);
    private static readonly string[] PkParamNames = BuildPrefixedNames("@pk", EnqueueMessagesChunkSize);

    private static readonly string[] DidParamNames = BuildPrefixedNames("@did", EnqueueDeliveriesChunkSize);
    private static readonly string[] OmidParamNames = BuildPrefixedNames("@omid", EnqueueDeliveriesChunkSize);
    private static readonly string[] TnParamNames = BuildPrefixedNames("@tn", EnqueueDeliveriesChunkSize);
    private static readonly string[] DstParamNames = BuildPrefixedNames("@dst", EnqueueDeliveriesChunkSize);
    private static readonly string[] RkParamNames = BuildPrefixedNames("@rk", EnqueueDeliveriesChunkSize);
    private static readonly string[] StParamNames = BuildPrefixedNames("@st", EnqueueDeliveriesChunkSize);
    private static readonly string[] AcParamNames = BuildPrefixedNames("@ac", EnqueueDeliveriesChunkSize);
    private static readonly string[] NaParamNames = BuildPrefixedNames("@na", EnqueueDeliveriesChunkSize);

    private static readonly string[] MarkIdParamNames = BuildPrefixedNames("@i", MaxBatchMarkChunkSize);
    private static readonly string[] MarkTokenParamNames = BuildPrefixedNames("@t", MaxBatchMarkChunkSize);

    [GeneratedRegex(@"\A[A-Za-z_][A-Za-z0-9_]{0,62}\z", RegexOptions.CultureInvariant)]
    private static partial Regex PostgreSqlSchemaRegex();

    private static readonly IReadOnlyDictionary<string, string> EmptyHeaders = FrozenDictionary<string, string>.Empty;
    private static readonly TimeSpan MaxPgHistoryAge = TimeSpan.FromDays(365 * 4000);

    private readonly string? _normalizedConnectionString;
    private int _loggedUnsafeConnectionString;

    public PostgreSqlDapperPersistenceProvider(
        IOptions<AsterDapperMessagingOptions> optionsAccessor,
        ILogger<PostgreSqlDapperPersistenceProvider> logger)
    {
        ArgumentNullException.ThrowIfNull(optionsAccessor);
        ArgumentNullException.ThrowIfNull(logger);

        var connStr = optionsAccessor.Value.ConnectionString;
        if (!string.IsNullOrWhiteSpace(connStr))
        {
            if (!IsIncludeErrorDetailExplicitlyFalse(connStr)
                && Interlocked.Exchange(ref _loggedUnsafeConnectionString, 1) == 0)
            {
                DapperLog.PostgreSqlErrorDetailForcedOff(logger);
            }

            _normalizedConnectionString = ValidateAndBuildConnectionString(connStr);
        }
    }

    public string ProviderName => ProviderNameValue;

    public bool SupportsBulkInsert(DbConnection connection, DbTransaction transaction) =>
        connection is NpgsqlConnection && transaction is NpgsqlTransaction;

    public static void ValidateSchemaNameStatic(string? schema, List<string> errors)
    {
        var before = errors.Count;
        DapperSchemaValidation.ValidateCommonSchema(schema, ProviderNameValue, errors);
        if (errors.Count > before || schema is null)
        {
            return;
        }

        if (!PostgreSqlSchemaRegex().IsMatch(schema) || Encoding.UTF8.GetByteCount(schema) > MaxIdentifierBytes)
        {
            errors.Add($"Dapper PostgreSql schema '{schema}' must match '\\A[A-Za-z_][A-Za-z0-9_]{{0,62}}\\z' and fit within 63 UTF-8 bytes.");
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

    private static string QuoteIdentifier(string identifier) =>
        $"\"{identifier.Replace("\"", "\"\"", StringComparison.Ordinal)}\"";

    public DbConnection CreateConnection(IServiceProvider serviceProvider, AsterDapperMessagingOptions options, ILogger logger)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (options.ConnectionFactory is not null)
        {
            var conn = options.ConnectionFactory(serviceProvider)
                ?? throw new InvalidOperationException("AsterDapperMessagingOptions.ConnectionFactory returned null.");
            return conn;
        }

        if (_normalizedConnectionString is not null)
        {
            return new NpgsqlConnection(_normalizedConnectionString);
        }

        if (string.IsNullOrWhiteSpace(options.ConnectionString))
        {
            throw new MessagingConfigurationException(["PostgreSQL Dapper connection string must be provided."]);
        }

        if (!IsIncludeErrorDetailExplicitlyFalse(options.ConnectionString)
            && Interlocked.Exchange(ref _loggedUnsafeConnectionString, 1) == 0)
        {
            DapperLog.PostgreSqlErrorDetailForcedOff(logger);
        }

        return new NpgsqlConnection(ValidateAndBuildConnectionString(options.ConnectionString));
    }

    internal static string ValidateAndBuildConnectionString(string connectionString)
    {
        NpgsqlConnectionStringBuilder builder;
        try
        {
            builder = new NpgsqlConnectionStringBuilder(connectionString);
        }
        catch (Exception)
        {
            // Never leak connection string credentials via exception message or inner exception.
            throw new MessagingConfigurationException(["PostgreSQL connection string is invalid."]);
        }

        if (string.IsNullOrWhiteSpace(builder.Host))
        {
            throw new MessagingConfigurationException(["PostgreSQL connection string must specify a Host."]);
        }

        builder.IncludeErrorDetail = false;
        builder.Enlist = false;
        return builder.ConnectionString;
    }

    internal static bool IsIncludeErrorDetailExplicitlyFalse(string? connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString))
        {
            return false;
        }

        try
        {
            var rawBuilder = new DbConnectionStringBuilder
            {
                ConnectionString = connectionString,
            };

            var hasExplicitFalse = false;
            foreach (string key in rawBuilder.Keys)
            {
                if (!IsIncludeErrorDetailKey(key))
                {
                    continue;
                }

                var rawValue = rawBuilder[key]?.ToString()?.Trim();
                if (!bool.TryParse(rawValue, out var enabled) || enabled)
                {
                    return false;
                }

                hasExplicitFalse = true;
            }

            return hasExplicitFalse;
        }
        catch (Exception)
        {
            return false;
        }
    }

    private static bool IsIncludeErrorDetailKey(string key)
    {
        const string canonical = "includeerrordetail";
        var idx = 0;
        foreach (var ch in key)
        {
            if (char.IsWhiteSpace(ch))
            {
                continue;
            }

            var folded = ch is >= 'A' and <= 'Z' ? (char)(ch + ('a' - 'A')) : ch;
            if (idx >= canonical.Length || folded != canonical[idx])
            {
                return false;
            }

            idx++;
        }

        return idx == canonical.Length;
    }

    public bool IsTransientConflict(Exception exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is PostgresException pgEx
                && pgEx.SqlState is DeadlockSqlState or SerializationFailureSqlState)
            {
                return true;
            }
        }

        return false;
    }

    public async Task EnsureSchemaAsync(DbConnection connection, string schema, TimeSpan commandTimeout, CancellationToken cancellationToken)
    {
        var validated = RequireValidSchema(schema);
        var qSchema = QuoteIdentifier(validated);
        var scriptSql = LoadEmbeddedScript(InitialScriptResourceName)
            .Replace("__SCHEMA__", validated, StringComparison.Ordinal);

        var timeoutSec = ToTimeoutSeconds(commandTimeout);
        var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
        await using (tx.ConfigureAwait(false))
        {
            await connection.ExecuteAsync(new CommandDefinition(
                "SELECT pg_advisory_xact_lock(hashtext(@lockKey));",
                new { lockKey = $"AsterDapperSchema:{validated}" },
                tx,
                timeoutSec,
                cancellationToken: cancellationToken)).ConfigureAwait(false);

            await connection.ExecuteAsync(new CommandDefinition(
                scriptSql,
                transaction: tx,
                commandTimeout: timeoutSec,
                cancellationToken: cancellationToken)).ConfigureAwait(false);

            var versionSql = $"""
                INSERT INTO {qSchema}."__AsterDapperSchemaVersions" ("ScriptName")
                VALUES (@scriptName)
                ON CONFLICT ("ScriptName") DO NOTHING;
                """;
            await connection.ExecuteAsync(new CommandDefinition(
                versionSql,
                new { scriptName = InitialScriptName },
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
                CASE WHEN EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = @schema) THEN 1 ELSE 0 END AS "SchemaExists",
                CASE WHEN EXISTS (
                    SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = @schema AND c.relname = 'OutboxMessages' AND c.relkind IN ('r', 'p')
                ) THEN 1 ELSE 0 END AS "HasOutboxMessages",
                CASE WHEN EXISTS (
                    SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = @schema AND c.relname = 'OutboxDeliveries' AND c.relkind IN ('r', 'p')
                ) THEN 1 ELSE 0 END AS "HasOutboxDeliveries",
                CASE WHEN EXISTS (
                    SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = @schema AND c.relname = 'InboxMessages' AND c.relkind IN ('r', 'p')
                ) THEN 1 ELSE 0 END AS "HasInboxMessages",
                CASE WHEN EXISTS (
                    SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = @schema AND c.relname = 'SagaStates' AND c.relkind IN ('r', 'p')
                ) THEN 1 ELSE 0 END AS "HasSagaStates",
                CASE WHEN EXISTS (
                    SELECT 1
                    FROM pg_attribute a
                    JOIN pg_class c ON c.oid = a.attrelid
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = @schema
                      AND c.relname = 'OutboxDeliveries'
                      AND a.attname = 'Sequence'
                      AND a.attnum > 0
                      AND NOT a.attisdropped
                ) THEN 1 ELSE 0 END AS "HasSequenceColumn",
                CASE WHEN EXISTS (
                    SELECT 1 FROM pg_indexes
                    WHERE schemaname = @schema AND tablename = 'OutboxDeliveries' AND indexname = 'IX_OutboxDeliveries_Claim'
                ) THEN 1 ELSE 0 END AS "HasClaimIndex",
                CASE WHEN EXISTS (
                    SELECT 1 FROM pg_indexes
                    WHERE schemaname = @schema AND tablename = 'OutboxMessages' AND indexname = 'UX_OutboxMessages_MessageId'
                ) THEN 1 ELSE 0 END AS "HasMessageIdIndex";
            """;

        var row = await connection.QuerySingleAsync<StartupSchemaRow>(new CommandDefinition(
            sql,
            new { schema = validated },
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
        var qSchema = QuoteIdentifier(RequireValidSchema(schema));
        var timeoutSec = ToTimeoutSeconds(commandTimeout);

        ValidateMessage(message);
        ValidateDeliveries(deliveries);

        if (deliveries.Count == 0)
        {
            var msgSql = $"""
                INSERT INTO {qSchema}."OutboxMessages"
                    ("Id", "MessageId", "MessageType", "SchemaVersion", "ContentType", "Payload", "Headers", "CreatedAtUtc", "CorrelationId", "CausationId", "TraceParent", "TenantId", "PartitionKey")
                VALUES
                    (@Id, @MessageId, @MessageType, @SchemaVersion, @ContentType, @Payload, @Headers, @CreatedAtUtc, @CorrelationId, @CausationId, @TraceParent, @TenantId, @PartitionKey);
                """;
            var singleDp = BuildSingleMessageParameters(message, extraCapacity: 0);
            await ExecuteCommandInSavepointAsync(
                connection,
                transaction,
                msgSql,
                singleDp,
                timeoutSec,
                cancellationToken).ConfigureAwait(false);
            return;
        }

        if (deliveries.Count <= EnqueueDeliveriesChunkSize)
        {
            var dp = BuildSingleMessageParameters(message, extraCapacity: deliveries.Count * 8);
            var sb = new StringBuilder(deliveries.Count * 110 + 576);
            sb.Append("WITH ins_msg AS (INSERT INTO ").Append(qSchema).Append(".\"OutboxMessages\" ")
                .Append("(\"Id\", \"MessageId\", \"MessageType\", \"SchemaVersion\", \"ContentType\", \"Payload\", \"Headers\", \"CreatedAtUtc\", \"CorrelationId\", \"CausationId\", \"TraceParent\", \"TenantId\", \"PartitionKey\") ")
                .Append("VALUES (@Id, @MessageId, @MessageType, @SchemaVersion, @ContentType, @Payload, @Headers, @CreatedAtUtc, @CorrelationId, @CausationId, @TraceParent, @TenantId, @PartitionKey) ")
                .Append("RETURNING \"Id\") ");
            AppendDeliveriesInsertSql(sb, dp, qSchema, deliveries, offset: 0, count: deliveries.Count, messageIdSourceExpr: "ins_msg.\"Id\"", crossJoinInsMsg: true);

            await ExecuteCommandInSavepointAsync(
                connection,
                transaction,
                sb.ToString(),
                dp,
                timeoutSec,
                cancellationToken).ConfigureAwait(false);
            return;
        }

        cancellationToken.ThrowIfCancellationRequested();
        var largeSavepointName = DapperGuidGenerator.CreateSavepointName();
        var largeSavepointSent = false;

        try
        {
            var msgSql = $"""
                SAVEPOINT {largeSavepointName}; INSERT INTO {qSchema}."OutboxMessages"
                    ("Id", "MessageId", "MessageType", "SchemaVersion", "ContentType", "Payload", "Headers", "CreatedAtUtc", "CorrelationId", "CausationId", "TraceParent", "TenantId", "PartitionKey")
                VALUES
                    (@Id, @MessageId, @MessageType, @SchemaVersion, @ContentType, @Payload, @Headers, @CreatedAtUtc, @CorrelationId, @CausationId, @TraceParent, @TenantId, @PartitionKey);
                """;
            var singleDp = BuildSingleMessageParameters(message, extraCapacity: 0);
            await ExecutePlainNonQueryAsync(connection, transaction, msgSql, singleDp, timeoutSec, cancellationToken)
                .ConfigureAwait(false);
            largeSavepointSent = true;

            await EnqueueDeliveriesMultiRowCoreAsync(
                connection,
                transaction,
                qSchema,
                deliveries,
                timeoutSec,
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (!largeSavepointSent && ex is OperationCanceledException && !ContainsPostgresException(ex))
        {
            await RecoverUnconfirmedMultiChunkSavepointAsync(
                connection,
                transaction,
                qSchema,
                message.Id,
                largeSavepointName,
                timeoutSec).ConfigureAwait(false);
            throw;
        }
        catch
        {
            await TryRollbackAndReleaseSavepointAsync(connection, transaction, largeSavepointName, timeoutSec)
                .ConfigureAwait(false);
            throw;
        }

        await ExecutePlainNonQueryAsync(
            connection,
            transaction,
            $"RELEASE SAVEPOINT {largeSavepointName};",
            parameters: null,
            timeoutSec,
            CancellationToken.None).ConfigureAwait(false);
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
        var qSchema = QuoteIdentifier(RequireValidSchema(schema));
        var timeoutSec = ToTimeoutSeconds(commandTimeout);

        ValidateMessages(messages);
        ValidateDeliveries(deliveries);

        if (messages.Count == 0)
        {
            if (deliveries.Count == 0)
            {
                return;
            }

            await ExecuteInSavepointAsync(
                connection,
                transaction,
                timeoutSec,
                () => EnqueueDeliveriesMultiRowCoreAsync(
                    connection,
                    transaction,
                    qSchema,
                    deliveries,
                    timeoutSec,
                    cancellationToken),
                cancellationToken).ConfigureAwait(false);
            return;
        }

        if (messages.Count <= EnqueueMessagesChunkSize && deliveries.Count == 0)
        {
            var (singleChunkSql, singleChunkParams) = BuildBatchMessagesCommand(
                qSchema,
                messages,
                offset: 0,
                count: messages.Count,
                leadingSavepointName: null);
            await ExecuteCommandInSavepointAsync(
                connection,
                transaction,
                singleChunkSql,
                singleChunkParams,
                timeoutSec,
                cancellationToken).ConfigureAwait(false);
            return;
        }

        cancellationToken.ThrowIfCancellationRequested();
        var savepointName = DapperGuidGenerator.CreateSavepointName();
        var savepointSent = false;

        try
        {
            for (var offset = 0; offset < messages.Count; offset += EnqueueMessagesChunkSize)
            {
                var count = Math.Min(EnqueueMessagesChunkSize, messages.Count - offset);
                var (sql, dp) = BuildBatchMessagesCommand(
                    qSchema,
                    messages,
                    offset,
                    count,
                    leadingSavepointName: offset == 0 ? savepointName : null);

                await ExecutePlainNonQueryAsync(connection, transaction, sql, dp, timeoutSec, cancellationToken)
                    .ConfigureAwait(false);
                savepointSent = true;
            }

            if (deliveries.Count > 0)
            {
                await EnqueueDeliveriesMultiRowCoreAsync(
                    connection,
                    transaction,
                    qSchema,
                    deliveries,
                    timeoutSec,
                    cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (!savepointSent && ex is OperationCanceledException && !ContainsPostgresException(ex))
        {
            await RecoverUnconfirmedMultiChunkSavepointAsync(
                connection,
                transaction,
                qSchema,
                messages[0].Id,
                savepointName,
                timeoutSec).ConfigureAwait(false);
            throw;
        }
        catch
        {
            await TryRollbackAndReleaseSavepointAsync(connection, transaction, savepointName, timeoutSec)
                .ConfigureAwait(false);
            throw;
        }

        // Send RELEASE SAVEPOINT separately on multi-chunk paths with CancellationToken.None so a late
        // OperationCanceledException after the final chunk executes cannot trigger ROLLBACK TO on a released savepoint.
        await ExecutePlainNonQueryAsync(
            connection,
            transaction,
            $"RELEASE SAVEPOINT {savepointName};",
            parameters: null,
            timeoutSec,
            CancellationToken.None).ConfigureAwait(false);
    }

    private static (string Sql, NpgsqlParameterList Parameters) BuildBatchMessagesCommand(
        string qSchema,
        IReadOnlyList<OutboxMessageRecord> messages,
        int offset,
        int count,
        string? leadingSavepointName)
    {
        var sb = new StringBuilder(count * 120 + 320);
        if (leadingSavepointName is not null)
        {
            sb.Append("SAVEPOINT ").Append(leadingSavepointName).Append("; ");
        }

        sb.Append("INSERT INTO ").Append(qSchema).Append(".\"OutboxMessages\" ")
            .Append("(\"Id\", \"MessageId\", \"MessageType\", \"SchemaVersion\", \"ContentType\", \"Payload\", \"Headers\", \"CreatedAtUtc\", \"CorrelationId\", \"CausationId\", \"TraceParent\", \"TenantId\", \"PartitionKey\") VALUES ");

        var dp = new NpgsqlParameterList(count * 13);
        for (var i = 0; i < count; i++)
        {
            if (i > 0)
            {
                sb.Append(',');
            }

            var suffix = Suffixes[i];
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

            var m = messages[offset + i];
            dp.AddUuid(IdParamNames[i], m.Id);
            dp.AddText(MidParamNames[i], m.MessageId);
            dp.AddText(MtyParamNames[i], m.MessageType);
            dp.AddInteger(SvParamNames[i], m.SchemaVersion);
            dp.AddText(CtParamNames[i], m.ContentType);
            dp.AddText(PlParamNames[i], m.PayloadText);
            dp.AddText(HdParamNames[i], m.HeadersJson);
            dp.AddTimestampTz(CaParamNames[i], DapperEnvelopeMapper.EnsureUtc(m.CreatedAtUtc));
            dp.AddText(CidParamNames[i], m.CorrelationId);
            dp.AddText(CauParamNames[i], m.CausationId);
            dp.AddText(TpParamNames[i], m.TraceParent);
            dp.AddText(TidParamNames[i], m.TenantId);
            dp.AddText(PkParamNames[i], m.PartitionKey);
        }

        sb.Append(';');
        return (sb.ToString(), dp);
    }

    private static async Task EnqueueDeliveriesMultiRowCoreAsync(
        DbConnection connection,
        DbTransaction transaction,
        string qSchema,
        IReadOnlyList<OutboxDeliveryRecord> deliveries,
        int timeoutSec,
        CancellationToken cancellationToken)
    {
        for (var offset = 0; offset < deliveries.Count; offset += EnqueueDeliveriesChunkSize)
        {
            var count = Math.Min(EnqueueDeliveriesChunkSize, deliveries.Count - offset);
            var sb = new StringBuilder(count * 100 + 260);
            var dp = new NpgsqlParameterList(count * 8);
            AppendDeliveriesInsertSql(sb, dp, qSchema, deliveries, offset, count, messageIdSourceExpr: null, crossJoinInsMsg: false);

            await ExecutePlainNonQueryAsync(connection, transaction, sb.ToString(), dp, timeoutSec, cancellationToken)
                .ConfigureAwait(false);
        }
    }

    private static void AppendDeliveriesInsertSql(
        StringBuilder sb,
        NpgsqlParameterList dp,
        string qSchema,
        IReadOnlyList<OutboxDeliveryRecord> deliveries,
        int offset,
        int count,
        string? messageIdSourceExpr,
        bool crossJoinInsMsg)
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

        sb.Append("INSERT INTO ").Append(qSchema).Append(".\"OutboxDeliveries\" ")
            .Append("(\"Id\", \"OutboxMessageId\", \"TransportName\", \"Destination\", \"RoutingKey\", \"Status\", \"AttemptCount\"");
        if (anyScheduled)
        {
            sb.Append(", \"NextAttemptAtUtc\"");
        }

        sb.Append(crossJoinInsMsg
            ? $") SELECT v.did, {messageIdSourceExpr}, v.tn, v.dst, v.rk, v.st, v.ac"
            : ") SELECT v.did, v.omid, v.tn, v.dst, v.rk, v.st, v.ac");
        if (anyScheduled)
        {
            sb.Append(", COALESCE(v.na, now())");
        }

        sb.Append(" FROM (VALUES ");

        for (var i = 0; i < count; i++)
        {
            if (i > 0)
            {
                sb.Append(',');
            }

            var d = deliveries[offset + i];
            var suffix = Suffixes[i];

            sb.Append('(').Append(suffix).Append(",@did").Append(suffix);
            if (!crossJoinInsMsg)
            {
                sb.Append(",@omid").Append(suffix);
                dp.AddUuid(OmidParamNames[i], d.OutboxMessageId);
            }

            sb.Append(",@tn").Append(suffix)
                .Append(",@dst").Append(suffix)
                .Append(",@rk").Append(suffix)
                .Append(",@st").Append(suffix)
                .Append(",@ac").Append(suffix);

            if (anyScheduled)
            {
                if (d.ScheduledNextAttemptAtUtc.HasValue)
                {
                    sb.Append(",@na").Append(suffix);
                    dp.AddTimestampTz(NaParamNames[i], DapperEnvelopeMapper.EnsureUtc(d.ScheduledNextAttemptAtUtc.Value));
                }
                else
                {
                    sb.Append(",CAST(NULL AS timestamptz)");
                }
            }

            sb.Append(')');

            dp.AddUuid(DidParamNames[i], d.Id);
            dp.AddText(TnParamNames[i], d.TransportName);
            dp.AddText(DstParamNames[i], d.Destination);
            dp.AddText(RkParamNames[i], d.RoutingKey);
            dp.AddSmallint(StParamNames[i], d.Status);
            dp.AddInteger(AcParamNames[i], d.AttemptCount);
        }

        sb.Append(crossJoinInsMsg
            ? ") AS v(ord, did, tn, dst, rk, st, ac"
            : ") AS v(ord, did, omid, tn, dst, rk, st, ac");
        if (anyScheduled)
        {
            sb.Append(", na");
        }

        sb.Append(crossJoinInsMsg ? ") CROSS JOIN ins_msg ORDER BY v.ord;" : ") ORDER BY v.ord;");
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
        if (connection is not NpgsqlConnection npgsqlConn || transaction is not NpgsqlTransaction)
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

        var qSchema = QuoteIdentifier(RequireValidSchema(schema));
        var timeoutSec = ToTimeoutSeconds(commandTimeout);

        ValidateMessages(messages);
        ValidateDeliveries(deliveries);

        await ExecuteInSavepointAsync(
            connection,
            transaction,
            timeoutSec,
            async () =>
            {
                var msgCopySql = $"""
                    COPY {qSchema}."OutboxMessages"
                        ("Id", "MessageId", "MessageType", "SchemaVersion", "ContentType", "Payload", "Headers", "CreatedAtUtc", "CorrelationId", "CausationId", "TraceParent", "TenantId", "PartitionKey")
                    FROM STDIN (FORMAT BINARY)
                    """;

                var msgWriter = await npgsqlConn.BeginBinaryImportAsync(msgCopySql, cancellationToken).ConfigureAwait(false);
                await using (msgWriter.ConfigureAwait(false))
                {
                    msgWriter.Timeout = commandTimeout;
                    for (var i = 0; i < messages.Count; i++)
                    {
                        var m = messages[i];
                        await msgWriter.StartRowAsync(cancellationToken).ConfigureAwait(false);
                        await msgWriter.WriteAsync(m.Id, NpgsqlDbType.Uuid, cancellationToken).ConfigureAwait(false);
                        await msgWriter.WriteAsync(m.MessageId, NpgsqlDbType.Varchar, cancellationToken).ConfigureAwait(false);
                        await msgWriter.WriteAsync(m.MessageType, NpgsqlDbType.Varchar, cancellationToken).ConfigureAwait(false);
                        await msgWriter.WriteAsync(m.SchemaVersion, NpgsqlDbType.Integer, cancellationToken).ConfigureAwait(false);
                        await msgWriter.WriteAsync(m.ContentType, NpgsqlDbType.Varchar, cancellationToken).ConfigureAwait(false);
                        await msgWriter.WriteAsync(m.PayloadText, NpgsqlDbType.Text, cancellationToken).ConfigureAwait(false);
                        await msgWriter.WriteAsync(m.HeadersJson, NpgsqlDbType.Text, cancellationToken).ConfigureAwait(false);
                        await msgWriter.WriteAsync(DapperEnvelopeMapper.EnsureUtc(m.CreatedAtUtc), NpgsqlDbType.TimestampTz, cancellationToken).ConfigureAwait(false);
                        await WriteNullableAsync(msgWriter, m.CorrelationId, NpgsqlDbType.Varchar, cancellationToken).ConfigureAwait(false);
                        await WriteNullableAsync(msgWriter, m.CausationId, NpgsqlDbType.Varchar, cancellationToken).ConfigureAwait(false);
                        await WriteNullableAsync(msgWriter, m.TraceParent, NpgsqlDbType.Varchar, cancellationToken).ConfigureAwait(false);
                        await WriteNullableAsync(msgWriter, m.TenantId, NpgsqlDbType.Varchar, cancellationToken).ConfigureAwait(false);
                        await WriteNullableAsync(msgWriter, m.PartitionKey, NpgsqlDbType.Varchar, cancellationToken).ConfigureAwait(false);
                    }

                    await msgWriter.CompleteAsync(cancellationToken).ConfigureAwait(false);
                }

                var includeNextAttempt = deliveries.Count > 0 && deliveries[0].ScheduledNextAttemptAtUtc.HasValue;
                var delCopySql = includeNextAttempt
                    ? $"""
                        COPY {qSchema}."OutboxDeliveries"
                            ("Id", "OutboxMessageId", "TransportName", "Destination", "RoutingKey", "Status", "AttemptCount", "NextAttemptAtUtc")
                        FROM STDIN (FORMAT BINARY)
                        """
                    : $"""
                        COPY {qSchema}."OutboxDeliveries"
                            ("Id", "OutboxMessageId", "TransportName", "Destination", "RoutingKey", "Status", "AttemptCount")
                        FROM STDIN (FORMAT BINARY)
                        """;

                var delWriter = await npgsqlConn.BeginBinaryImportAsync(delCopySql, cancellationToken).ConfigureAwait(false);
                await using (delWriter.ConfigureAwait(false))
                {
                    delWriter.Timeout = commandTimeout;
                    for (var i = 0; i < deliveries.Count; i++)
                    {
                        var d = deliveries[i];
                        await delWriter.StartRowAsync(cancellationToken).ConfigureAwait(false);
                        await delWriter.WriteAsync(d.Id, NpgsqlDbType.Uuid, cancellationToken).ConfigureAwait(false);
                        await delWriter.WriteAsync(d.OutboxMessageId, NpgsqlDbType.Uuid, cancellationToken).ConfigureAwait(false);
                        await delWriter.WriteAsync(d.TransportName, NpgsqlDbType.Varchar, cancellationToken).ConfigureAwait(false);
                        await delWriter.WriteAsync(d.Destination, NpgsqlDbType.Varchar, cancellationToken).ConfigureAwait(false);
                        await WriteNullableAsync(delWriter, d.RoutingKey, NpgsqlDbType.Varchar, cancellationToken).ConfigureAwait(false);
                        await delWriter.WriteAsync((short)d.Status, NpgsqlDbType.Smallint, cancellationToken).ConfigureAwait(false);
                        await delWriter.WriteAsync(d.AttemptCount, NpgsqlDbType.Integer, cancellationToken).ConfigureAwait(false);
                        if (includeNextAttempt)
                        {
                            var scheduled = d.ScheduledNextAttemptAtUtc
                                ?? throw new InvalidOperationException("Scheduled bulk insert expected ScheduledNextAttemptAtUtc.");
                            await delWriter.WriteAsync(DapperEnvelopeMapper.EnsureUtc(scheduled), NpgsqlDbType.TimestampTz, cancellationToken).ConfigureAwait(false);
                        }
                    }

                    await delWriter.CompleteAsync(cancellationToken).ConfigureAwait(false);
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
        var qSchema = QuoteIdentifier(RequireValidSchema(schema));
        var timeoutSec = ToTimeoutSeconds(commandTimeout);
        var transports = transportNames as string[] ?? transportNames.ToArray();
        for (var i = 0; i < transports.Length; i++)
        {
            DapperSchemaValidation.ValidateRequiredMaxLength(transports[i], DapperSchemaValidation.MaxTransportNameLength, nameof(transportNames));
        }

        var isNative = connection is NpgsqlConnection;
        var dp = new NpgsqlParameterList(isNative ? 3 : 2 + transports.Length);
        dp.AddInteger("@batchSize", batchSize);
        var leaseExpr = AddIntervalParameter(dp, "@leaseDuration", leaseDuration, isNative);

        string transportPredicate;
        if (isNative)
        {
            dp.AddTextArray("@transports", transports);
            transportPredicate = "d.\"TransportName\" = ANY(@transports)";
        }
        else
        {
            var paramNames = new string[transports.Length];
            for (var i = 0; i < transports.Length; i++)
            {
                var p = string.Create(CultureInfo.InvariantCulture, $"@t{i}");
                paramNames[i] = p;
                dp.AddText(p, transports[i]);
            }

            transportPredicate = $"d.\"TransportName\" IN ({string.Join(", ", paramNames)})";
        }

        var sql = $"""
            WITH params AS (
                SELECT now() AS "NowUtc"
            ),
            candidates AS (
                SELECT d."Id", d."NextAttemptAtUtc" AS "SortNextAttemptAtUtc", d."CreatedAtUtc" AS "SortCreatedAtUtc", d."Sequence" AS "SortSequence"
                FROM {qSchema}."OutboxDeliveries" d
                CROSS JOIN params p
                WHERE d."Status" < 2
                  AND d."NextAttemptAtUtc" <= p."NowUtc"
                  AND {transportPredicate}
                ORDER BY d."NextAttemptAtUtc" ASC, d."CreatedAtUtc" ASC, d."Sequence" ASC, d."Id" ASC
                LIMIT @batchSize
                FOR UPDATE OF d SKIP LOCKED
            ),
            updated AS (
                UPDATE {qSchema}."OutboxDeliveries" d
                SET "Status" = 1,
                    "AttemptCount" = d."AttemptCount" + 1,
                    "LeaseToken" = gen_random_uuid(),
                    "LeaseUntilUtc" = p."NowUtc" + {leaseExpr},
                    "NextAttemptAtUtc" = p."NowUtc" + {leaseExpr}
                FROM candidates c
                CROSS JOIN params p
                WHERE d."Id" = c."Id"
                RETURNING
                    d."Id",
                    d."LeaseToken",
                    d."AttemptCount",
                    d."TransportName",
                    d."Destination",
                    d."RoutingKey",
                    d."OutboxMessageId",
                    c."SortNextAttemptAtUtc",
                    c."SortCreatedAtUtc",
                    c."SortSequence"
            )
            SELECT
                u."Id",
                u."LeaseToken",
                u."AttemptCount",
                u."TransportName",
                u."Destination",
                u."RoutingKey",
                m."MessageId",
                m."MessageType",
                m."SchemaVersion",
                m."ContentType",
                m."Payload",
                m."Headers",
                m."CreatedAtUtc",
                m."CorrelationId",
                m."CausationId",
                m."TraceParent",
                m."TenantId",
                m."PartitionKey"
            FROM updated u
            LEFT JOIN {qSchema}."OutboxMessages" m ON m."Id" = u."OutboxMessageId"
            ORDER BY u."SortNextAttemptAtUtc" ASC, u."SortCreatedAtUtc" ASC, u."SortSequence" ASC, u."Id" ASC;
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
        var qSchema = QuoteIdentifier(RequireValidSchema(schema));

        var sql = $"""
            UPDATE {qSchema}."OutboxDeliveries"
            SET "Status" = 2,
                "PublishedAtUtc" = now(),
                "LeaseToken" = NULL,
                "LeaseUntilUtc" = NULL,
                "LastError" = NULL
            WHERE "Id" = @id AND "LeaseToken" = @leaseToken AND "Status" = 1;
            """;

        var rows = await connection.ExecuteAsync(new CommandDefinition(
            sql,
            new { id = deliveryId, leaseToken },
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

        var qSchema = QuoteIdentifier(RequireValidSchema(schema));
        var timeoutSec = ToTimeoutSeconds(commandTimeout);
        var isNative = connection is NpgsqlConnection;

        List<Guid>? lost = null;
        for (var offset = 0; offset < deliveries.Count; offset += MaxBatchMarkChunkSize)
        {
            var chunkCount = Math.Min(MaxBatchMarkChunkSize, deliveries.Count - offset);
            IEnumerable<Guid> updated;

            if (isNative)
            {
                var sql = $"""
                    UPDATE {qSchema}."OutboxDeliveries" AS d
                    SET "Status" = 2,
                        "PublishedAtUtc" = now(),
                        "LeaseToken" = NULL,
                        "LeaseUntilUtc" = NULL,
                        "LastError" = NULL
                    FROM unnest(@ids, @tokens) AS v(id, token)
                    WHERE d."Id" = v.id
                      AND d."LeaseToken" = v.token
                      AND d."Status" = 1
                      AND v.id <> '00000000-0000-0000-0000-000000000000'
                      AND v.token <> '00000000-0000-0000-0000-000000000000'
                    RETURNING d."Id";
                    """;

                var ids = new Guid[chunkCount];
                var tokens = new Guid[chunkCount];
                for (var i = 0; i < chunkCount; i++)
                {
                    var item = deliveries[offset + i];
                    ids[i] = item.DeliveryId;
                    tokens[i] = item.LeaseToken;
                }

                updated = await connection.QueryAsync<Guid>(new CommandDefinition(
                    sql,
                    new { ids, tokens },
                    commandTimeout: timeoutSec,
                    cancellationToken: cancellationToken)).ConfigureAwait(false);
            }
            else
            {
                var dp = new NpgsqlParameterList(chunkCount * 2);
                var sb = new StringBuilder(chunkCount * 40 + 256);
                sb.Append("UPDATE ").Append(qSchema).Append(".\"OutboxDeliveries\" AS d ")
                    .Append("SET \"Status\" = 2, \"PublishedAtUtc\" = now(), \"LeaseToken\" = NULL, \"LeaseUntilUtc\" = NULL, \"LastError\" = NULL ")
                    .Append("FROM (VALUES ");
                for (var i = 0; i < chunkCount; i++)
                {
                    if (i > 0)
                    {
                        sb.Append(',');
                    }

                    var item = deliveries[offset + i];
                    var suffix = Suffixes[i];
                    sb.Append("(CAST(@i").Append(suffix).Append(" AS uuid),CAST(@t").Append(suffix).Append(" AS uuid))");
                    dp.AddUuid(MarkIdParamNames[i], item.DeliveryId);
                    dp.AddUuid(MarkTokenParamNames[i], item.LeaseToken);
                }

                sb.Append(") AS v(id, token) WHERE d.\"Id\" = v.id AND d.\"LeaseToken\" = v.token AND d.\"Status\" = 1 ")
                    .Append("AND v.id <> '00000000-0000-0000-0000-000000000000' ")
                    .Append("AND v.token <> '00000000-0000-0000-0000-000000000000' ")
                    .Append("RETURNING d.\"Id\";");

                updated = await connection.QueryAsync<Guid>(new CommandDefinition(
                    sb.ToString(),
                    dp,
                    commandTimeout: timeoutSec,
                    cancellationToken: cancellationToken)).ConfigureAwait(false);
            }

            var updatedSet = new HashSet<Guid>(updated);

            for (var i = 0; i < chunkCount; i++)
            {
                var id = deliveries[offset + i].DeliveryId;
                if (!updatedSet.Contains(id))
                {
                    lost ??= [];
                    lost.Add(id);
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
        var qSchema = QuoteIdentifier(RequireValidSchema(schema));
        var dp = new NpgsqlParameterList(4);
        dp.AddUuid("@id", deliveryId);
        dp.AddUuid("@leaseToken", leaseToken);
        dp.AddText("@error", DapperEnvelopeMapper.TruncateError(error));
        var delayExpr = AddIntervalParameter(dp, "@delay", delay, connection is NpgsqlConnection);

        var sql = $"""
            UPDATE {qSchema}."OutboxDeliveries"
            SET "Status" = 0,
                "NextAttemptAtUtc" = now() + {delayExpr},
                "LeaseToken" = NULL,
                "LeaseUntilUtc" = NULL,
                "LastError" = @error
            WHERE "Id" = @id AND "LeaseToken" = @leaseToken AND "Status" = 1;
            """;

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
        var qSchema = QuoteIdentifier(RequireValidSchema(schema));

        var sql = $"""
            UPDATE {qSchema}."OutboxDeliveries"
            SET "Status" = 3,
                "DeadLetteredAtUtc" = now(),
                "LeaseToken" = NULL,
                "LeaseUntilUtc" = NULL,
                "LastError" = @error
            WHERE "Id" = @id AND "LeaseToken" = @leaseToken AND "Status" = 1;
            """;

        var rows = await connection.ExecuteAsync(new CommandDefinition(
            sql,
            new { id = deliveryId, leaseToken, error = DapperEnvelopeMapper.TruncateError(error) },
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
        var qSchema = QuoteIdentifier(RequireValidSchema(schema));
        var sql = $"""
            UPDATE {qSchema}."OutboxDeliveries"
            SET "Status" = 0,
                "AttemptCount" = CASE WHEN "AttemptCount" > 0 THEN "AttemptCount" - 1 ELSE 0 END,
                "NextAttemptAtUtc" = now(),
                "LeaseToken" = NULL,
                "LeaseUntilUtc" = NULL
            WHERE "Id" = @id AND "LeaseToken" = @leaseToken AND "Status" = 1;
            """;

        var rows = await connection.ExecuteAsync(new CommandDefinition(
            sql,
            new { id = deliveryId, leaseToken },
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
        var qSchema = QuoteIdentifier(RequireValidSchema(schema));
        var timeoutSec = ToTimeoutSeconds(commandTimeout);

        var countsSql = $"""
            SELECT
                COUNT(*) FILTER (WHERE "Status" = 0) AS "PendingCount",
                COUNT(*) FILTER (WHERE "Status" = 1) AS "LeasedCount"
            FROM {qSchema}."OutboxDeliveries"
            WHERE "Status" < 2;
            """;
        var dlqSql = $"""
            SELECT COUNT(*)
            FROM {qSchema}."OutboxDeliveries"
            WHERE "Status" = 3;
            """;
        var oldestSql = $"""
            SELECT EXTRACT(EPOCH FROM (now() - "NextAttemptAtUtc"))
            FROM {qSchema}."OutboxDeliveries"
            WHERE "Status" < 2 AND "Status" = 0 AND "NextAttemptAtUtc" <= now()
            ORDER BY "NextAttemptAtUtc" ASC
            LIMIT 1;
            """;

        var tx = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken).ConfigureAwait(false);
        await using (tx.ConfigureAwait(false))
        {
            var counts = await connection.QuerySingleAsync<RawStatsCountsRow>(new CommandDefinition(
                countsSql,
                transaction: tx,
                commandTimeout: timeoutSec,
                cancellationToken: cancellationToken)).ConfigureAwait(false);

            var deadLettered = await connection.ExecuteScalarAsync<long>(new CommandDefinition(
                dlqSql,
                transaction: tx,
                commandTimeout: timeoutSec,
                cancellationToken: cancellationToken)).ConfigureAwait(false);

            TimeSpan? oldestPendingAge = null;
            if (counts.PendingCount > 0)
            {
                var ageSeconds = await connection.ExecuteScalarAsync<double?>(new CommandDefinition(
                    oldestSql,
                    transaction: tx,
                    commandTimeout: timeoutSec,
                    cancellationToken: cancellationToken)).ConfigureAwait(false);
                if (ageSeconds.HasValue)
                {
                    oldestPendingAge = TimeSpan.FromSeconds(Math.Max(0.0, ageSeconds.Value));
                }
            }

            await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
            return new OutboxStatistics(counts.PendingCount, counts.LeasedCount, deadLettered, oldestPendingAge);
        }
    }

    public async Task<IReadOnlyList<OutboxDeadLetteredDelivery>> GetDeadLetteredAsync(
        DbConnection connection,
        string schema,
        int maxCount,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var qSchema = QuoteIdentifier(RequireValidSchema(schema));
        var sql = $"""
            SELECT
                d."Id",
                m."MessageId",
                m."MessageType",
                m."SchemaVersion",
                d."TransportName",
                d."Destination",
                d."AttemptCount",
                d."DeadLetteredAtUtc",
                d."LastError"
            FROM {qSchema}."OutboxDeliveries" d
            INNER JOIN {qSchema}."OutboxMessages" m ON m."Id" = d."OutboxMessageId"
            WHERE d."Status" = 3
            ORDER BY d."DeadLetteredAtUtc" ASC NULLS FIRST, d."CreatedAtUtc" ASC, d."Id" ASC
            LIMIT @maxCount;
            """;

        var rows = await connection.QueryAsync<RawDeadLetteredRow>(new CommandDefinition(
            sql,
            new { maxCount },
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

        var qSchema = QuoteIdentifier(RequireValidSchema(schema));
        var ids = deliveryIds as Guid[] ?? deliveryIds.ToArray();

        if (connection is NpgsqlConnection)
        {
            var sql = $"""
                UPDATE {qSchema}."OutboxDeliveries"
                SET "Status" = 0,
                    "AttemptCount" = 0,
                    "NextAttemptAtUtc" = now(),
                    "LeaseToken" = NULL,
                    "LeaseUntilUtc" = NULL,
                    "DeadLetteredAtUtc" = NULL,
                    "LastError" = NULL
                WHERE "Id" = ANY(@ids) AND "Status" = 3;
                """;

            return await connection.ExecuteAsync(new CommandDefinition(
                sql,
                new { ids },
                commandTimeout: ToTimeoutSeconds(commandTimeout),
                cancellationToken: cancellationToken)).ConfigureAwait(false);
        }

        var dp = new NpgsqlParameterList(ids.Length);
        var paramNames = new string[ids.Length];
        for (var i = 0; i < ids.Length; i++)
        {
            var p = string.Create(CultureInfo.InvariantCulture, $"@p{i}");
            paramNames[i] = p;
            dp.AddUuid(p, ids[i]);
        }

        var wrappedSql = $"""
            UPDATE {qSchema}."OutboxDeliveries"
            SET "Status" = 0,
                "AttemptCount" = 0,
                "NextAttemptAtUtc" = now(),
                "LeaseToken" = NULL,
                "LeaseUntilUtc" = NULL,
                "DeadLetteredAtUtc" = NULL,
                "LastError" = NULL
            WHERE "Id" IN ({string.Join(", ", paramNames)}) AND "Status" = 3;
            """;

        return await connection.ExecuteAsync(new CommandDefinition(
            wrappedSql,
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

        var qSchema = QuoteIdentifier(RequireValidSchema(schema));
        var timeoutSec = ToTimeoutSeconds(commandTimeout);

        var lockMsgSql = $"""
            SELECT "Id"
            FROM {qSchema}."OutboxMessages"
            WHERE "MessageId" = @messageId
            FOR UPDATE;
            """;
        var lockDelSql = $"""
            SELECT "Status"
            FROM {qSchema}."OutboxDeliveries"
            WHERE "OutboxMessageId" = @msgId
            ORDER BY "Id"
            FOR UPDATE;
            """;
        var deleteSql = $"""
            DELETE FROM {qSchema}."OutboxMessages"
            WHERE "Id" = @msgId;
            """;

        var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
        await using (tx.ConfigureAwait(false))
        {
            var msgId = await connection.ExecuteScalarAsync<Guid?>(new CommandDefinition(
                lockMsgSql,
                new { messageId },
                tx,
                timeoutSec,
                cancellationToken: cancellationToken)).ConfigureAwait(false);
            if (!msgId.HasValue)
            {
                return false;
            }

            var statuses = await connection.QueryAsync<short>(new CommandDefinition(
                lockDelSql,
                new { msgId = msgId.Value },
                tx,
                timeoutSec,
                cancellationToken: cancellationToken)).ConfigureAwait(false);

            foreach (var status in statuses)
            {
                if (status != (short)OutboxDeliveryStatus.Pending)
                {
                    return false;
                }
            }

            var deleted = await connection.ExecuteAsync(new CommandDefinition(
                deleteSql,
                new { msgId = msgId.Value },
                tx,
                timeoutSec,
                cancellationToken: cancellationToken)).ConfigureAwait(false);

            await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
            return deleted == 1;
        }
    }

    public async Task<int> DeletePublishedOutboxOlderThanAsync(
        DbConnection connection,
        string schema,
        TimeSpan age,
        int batchSize,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var qSchema = QuoteIdentifier(RequireValidSchema(schema));
        var dp = new NpgsqlParameterList(2);
        dp.AddInteger("@batchSize", batchSize);
        var ageExpr = AddIntervalParameter(dp, "@age", ClampHistoryAge(age), connection is NpgsqlConnection);

        var sql = $"""
            WITH targets AS (
                SELECT m."Id"
                FROM {qSchema}."OutboxMessages" m
                WHERE EXISTS (
                    SELECT 1 FROM {qSchema}."OutboxDeliveries" d
                    WHERE d."OutboxMessageId" = m."Id"
                )
                AND NOT EXISTS (
                    SELECT 1 FROM {qSchema}."OutboxDeliveries" d
                    WHERE d."OutboxMessageId" = m."Id"
                      AND (d."Status" <> 2 OR d."PublishedAtUtc" IS NULL OR d."PublishedAtUtc" >= (now() - {ageExpr}))
                )
                ORDER BY m."CreatedAtUtc" ASC
                LIMIT @batchSize
                FOR UPDATE OF m SKIP LOCKED
            )
            DELETE FROM {qSchema}."OutboxMessages" m
            USING targets t
            WHERE m."Id" = t."Id";
            """;

        return await connection.ExecuteAsync(new CommandDefinition(
            sql,
            dp,
            commandTimeout: ToTimeoutSeconds(commandTimeout),
            cancellationToken: cancellationToken)).ConfigureAwait(false);
    }

    public async Task<int> DeleteProcessedInboxOlderThanAsync(
        DbConnection connection,
        string schema,
        TimeSpan age,
        int batchSize,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var qSchema = QuoteIdentifier(RequireValidSchema(schema));
        var dp = new NpgsqlParameterList(2);
        dp.AddInteger("@batchSize", batchSize);
        var ageExpr = AddIntervalParameter(dp, "@age", ClampHistoryAge(age), connection is NpgsqlConnection);

        var sql = $"""
            WITH targets AS (
                SELECT i."ConsumerName", i."TransportName", i."MessageId"
                FROM {qSchema}."InboxMessages" i
                WHERE i."ProcessedAtUtc" < (now() - {ageExpr})
                ORDER BY i."ProcessedAtUtc" ASC
                LIMIT @batchSize
                FOR UPDATE OF i SKIP LOCKED
            )
            DELETE FROM {qSchema}."InboxMessages" i
            USING targets t
            WHERE i."ConsumerName" = t."ConsumerName"
              AND i."TransportName" = t."TransportName"
              AND i."MessageId" = t."MessageId";
            """;

        return await connection.ExecuteAsync(new CommandDefinition(
            sql,
            dp,
            commandTimeout: ToTimeoutSeconds(commandTimeout),
            cancellationToken: cancellationToken)).ConfigureAwait(false);
    }

    public async Task<int> DeleteCompletedSagasOlderThanAsync(
        DbConnection connection,
        string schema,
        TimeSpan age,
        int batchSize,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken)
    {
        var qSchema = QuoteIdentifier(RequireValidSchema(schema));
        var dp = new NpgsqlParameterList(2);
        dp.AddInteger("@batchSize", batchSize);
        var ageExpr = AddIntervalParameter(dp, "@age", ClampHistoryAge(age), connection is NpgsqlConnection);

        var sql = $"""
            WITH targets AS (
                SELECT s."SagaName", s."CorrelationId"
                FROM {qSchema}."SagaStates" s
                WHERE s."CompletedAtUtc" IS NOT NULL
                  AND s."CompletedAtUtc" < (now() - {ageExpr})
                ORDER BY s."CompletedAtUtc" ASC
                LIMIT @batchSize
                FOR UPDATE OF s SKIP LOCKED
            )
            DELETE FROM {qSchema}."SagaStates" s
            USING targets t
            WHERE s."SagaName" = t."SagaName"
              AND s."CorrelationId" = t."CorrelationId";
            """;

        return await connection.ExecuteAsync(new CommandDefinition(
            sql,
            dp,
            commandTimeout: ToTimeoutSeconds(commandTimeout),
            cancellationToken: cancellationToken)).ConfigureAwait(false);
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
        DapperSchemaValidation.ValidateRequiredMaxLength(consumerName, DapperSchemaValidation.MaxConsumerNameLength, nameof(consumerName));
        DapperSchemaValidation.ValidateRequiredMaxLength(transportName, DapperSchemaValidation.MaxTransportNameLength, nameof(transportName));
        DapperSchemaValidation.ValidateRequiredMaxLength(messageId, DapperSchemaValidation.MaxMessageIdLength, nameof(messageId));

        var qSchema = QuoteIdentifier(RequireValidSchema(schema));
        var sql = $"""
            SELECT 1
            FROM {qSchema}."InboxMessages"
            WHERE "ConsumerName" = @consumerName
              AND "TransportName" = @transportName
              AND "MessageId" = @messageId
            LIMIT 1;
            """;

        var scalar = await connection.ExecuteScalarAsync<int?>(new CommandDefinition(
            sql,
            new { consumerName, transportName, messageId },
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
        DapperSchemaValidation.ValidateRequiredMaxLength(record.ConsumerName, DapperSchemaValidation.MaxConsumerNameLength, nameof(record.ConsumerName));
        DapperSchemaValidation.ValidateRequiredMaxLength(record.TransportName, DapperSchemaValidation.MaxTransportNameLength, nameof(record.TransportName));
        DapperSchemaValidation.ValidateRequiredMaxLength(record.MessageId, DapperSchemaValidation.MaxMessageIdLength, nameof(record.MessageId));
        DapperSchemaValidation.ValidateRequiredMaxLength(record.MessageType, DapperSchemaValidation.MaxMessageTypeLength, nameof(record.MessageType));

        var qSchema = QuoteIdentifier(RequireValidSchema(schema));
        var sql = $"""
            INSERT INTO {qSchema}."InboxMessages"
                ("ConsumerName", "TransportName", "MessageId", "MessageType", "ProcessedAtUtc")
            VALUES
                (@consumerName, @transportName, @messageId, @messageType, @processedAtUtc)
            ON CONFLICT ("ConsumerName", "TransportName", "MessageId") DO NOTHING
            RETURNING 1;
            """;

        try
        {
            var scalar = await connection.ExecuteScalarAsync<int?>(new CommandDefinition(
                sql,
                new
                {
                    consumerName = record.ConsumerName,
                    transportName = record.TransportName,
                    messageId = record.MessageId,
                    messageType = record.MessageType,
                    processedAtUtc = DapperEnvelopeMapper.EnsureUtc(record.ProcessedAtUtc),
                },
                transaction,
                ToTimeoutSeconds(commandTimeout),
                cancellationToken: cancellationToken)).ConfigureAwait(false);
            return scalar.HasValue;
        }
        catch (PostgresException ex) when (ex.SqlState == UniqueViolationSqlState
            && string.Equals(ex.ConstraintName, "PK_InboxMessages", StringComparison.Ordinal))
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
        DapperSchemaValidation.ValidateRequiredMaxLength(sagaName, DapperSchemaValidation.MaxSagaNameLength, nameof(sagaName));
        DapperSchemaValidation.ValidateRequiredMaxLength(correlationId, DapperSchemaValidation.MaxCorrelationIdLength, nameof(correlationId));

        var qSchema = QuoteIdentifier(RequireValidSchema(schema));
        var sql = $"""
            SELECT "CurrentState", "Data", "CompletedAtUtc", "Version", "TenantId"
            FROM {qSchema}."SagaStates"
            WHERE "SagaName" = @sagaName AND "CorrelationId" = @correlationId;
            """;

        return await connection.QuerySingleOrDefaultAsync<RawSagaRow>(new CommandDefinition(
            sql,
            new { sagaName, correlationId },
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
        DapperSchemaValidation.ValidateRequiredMaxLength(record.SagaName, DapperSchemaValidation.MaxSagaNameLength, nameof(record.SagaName));
        DapperSchemaValidation.ValidateRequiredMaxLength(record.CorrelationId, DapperSchemaValidation.MaxCorrelationIdLength, nameof(record.CorrelationId));
        DapperSchemaValidation.ValidateOptionalMaxLength(record.TenantId, DapperSchemaValidation.MaxTenantIdLength, nameof(record.TenantId));
        DapperSchemaValidation.ValidateRequiredMaxLength(record.CurrentState, DapperSchemaValidation.MaxSagaStateLength, nameof(record.CurrentState));

        var qSchema = QuoteIdentifier(RequireValidSchema(schema));
        var initialVersion = Guid.NewGuid().ToByteArray();

        var sql = $"""
            INSERT INTO {qSchema}."SagaStates"
                ("SagaName", "CorrelationId", "TenantId", "CurrentState", "Data", "CreatedAtUtc", "UpdatedAtUtc", "CompletedAtUtc", "Version")
            VALUES
                (@sagaName, @correlationId, @tenantId, @currentState, @data, @utcNow, @utcNow, @completedAtUtc, @version);
            """;

        try
        {
            await connection.ExecuteAsync(new CommandDefinition(
                sql,
                new
                {
                    sagaName = record.SagaName,
                    correlationId = record.CorrelationId,
                    tenantId = record.TenantId,
                    currentState = record.CurrentState,
                    data = record.DataJson,
                    utcNow = DapperEnvelopeMapper.EnsureUtc(record.UtcNow),
                    completedAtUtc = record.CompletedAtUtc.HasValue ? DapperEnvelopeMapper.EnsureUtc(record.CompletedAtUtc.Value) : (DateTime?)null,
                    version = initialVersion,
                },
                transaction,
                ToTimeoutSeconds(commandTimeout),
                cancellationToken: cancellationToken)).ConfigureAwait(false);
        }
        catch (PostgresException ex) when (ex.SqlState == UniqueViolationSqlState
            && string.Equals(ex.ConstraintName, "PK_SagaStates", StringComparison.Ordinal))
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
        DapperSchemaValidation.ValidateRequiredMaxLength(record.SagaName, DapperSchemaValidation.MaxSagaNameLength, nameof(record.SagaName));
        DapperSchemaValidation.ValidateRequiredMaxLength(record.CorrelationId, DapperSchemaValidation.MaxCorrelationIdLength, nameof(record.CorrelationId));
        DapperSchemaValidation.ValidateOptionalMaxLength(record.TenantId, DapperSchemaValidation.MaxTenantIdLength, nameof(record.TenantId));
        DapperSchemaValidation.ValidateRequiredMaxLength(record.CurrentState, DapperSchemaValidation.MaxSagaStateLength, nameof(record.CurrentState));

        var qSchema = QuoteIdentifier(RequireValidSchema(schema));
        var timeoutSec = ToTimeoutSeconds(commandTimeout);

        if (transaction is not null)
        {
            return await UpdateSagaCoreAsync(connection, transaction, qSchema, record, timeoutSec, cancellationToken)
                .ConfigureAwait(false);
        }

        var localTx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
        await using (localTx.ConfigureAwait(false))
        {
            var outcome = await UpdateSagaCoreAsync(connection, localTx, qSchema, record, timeoutSec, cancellationToken)
                .ConfigureAwait(false);
            if (outcome == SagaUpdateOutcome.Updated)
            {
                await localTx.CommitAsync(CancellationToken.None).ConfigureAwait(false);
            }

            return outcome;
        }
    }

    private static async Task<SagaUpdateOutcome> UpdateSagaCoreAsync(
        DbConnection connection,
        DbTransaction transaction,
        string qSchema,
        RawSagaUpdateRecord record,
        int timeoutSec,
        CancellationToken cancellationToken)
    {
        var probeSql = $"""
            SELECT "TenantId"
            FROM {qSchema}."SagaStates"
            WHERE "SagaName" = @sagaName AND "CorrelationId" = @correlationId
            FOR UPDATE;
            """;

        var existing = await connection.QueryFirstOrDefaultAsync<RawTenantProbe>(new CommandDefinition(
            probeSql,
            new { sagaName = record.SagaName, correlationId = record.CorrelationId },
            transaction,
            timeoutSec,
            cancellationToken: cancellationToken)).ConfigureAwait(false);

        if (existing is null)
        {
            return SagaUpdateOutcome.ConcurrencyConflict;
        }

        if (!string.Equals(existing.TenantId, record.TenantId, StringComparison.Ordinal))
        {
            return SagaUpdateOutcome.TenantMismatch;
        }

        var nextVersion = Guid.NewGuid().ToByteArray();
        var updateSql = $"""
            UPDATE {qSchema}."SagaStates"
            SET "CurrentState" = @currentState,
                "Data" = @data,
                "CompletedAtUtc" = @completedAtUtc,
                "UpdatedAtUtc" = @utcNow,
                "Version" = @newVersion
            WHERE "SagaName" = @sagaName
              AND "CorrelationId" = @correlationId
              AND "Version" = @expectedVersion
            RETURNING 1;
            """;

        var scalar = await connection.ExecuteScalarAsync<int?>(new CommandDefinition(
            updateSql,
            new
            {
                currentState = record.CurrentState,
                data = record.DataJson,
                completedAtUtc = record.CompletedAtUtc.HasValue ? DapperEnvelopeMapper.EnsureUtc(record.CompletedAtUtc.Value) : (DateTime?)null,
                utcNow = DapperEnvelopeMapper.EnsureUtc(record.UtcNow),
                newVersion = nextVersion,
                sagaName = record.SagaName,
                correlationId = record.CorrelationId,
                expectedVersion = record.ExpectedVersion,
            },
            transaction,
            timeoutSec,
            cancellationToken: cancellationToken)).ConfigureAwait(false);

        return scalar.HasValue ? SagaUpdateOutcome.Updated : SagaUpdateOutcome.ConcurrencyConflict;
    }

    // PostgreSQL SAVEPOINT/RELEASE identifiers cannot be parameterized; execute savepoint-containing batches via
    // plain DbCommand instead of Dapper so unique savepoint names never pollute Dapper's static SqlMapper query cache.
    private static async Task ExecutePlainNonQueryAsync(
        DbConnection connection,
        DbTransaction transaction,
        string sql,
        NpgsqlParameterList? parameters,
        int timeoutSec,
        CancellationToken cancellationToken)
    {
        var cmd = connection.CreateCommand();
        await using (cmd.ConfigureAwait(false))
        {
            cmd.CommandText = sql;
            cmd.Transaction = transaction;
            cmd.CommandTimeout = timeoutSec;
            parameters?.AddTo(cmd);
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    private static async Task ExecuteCommandInSavepointAsync(
        DbConnection connection,
        DbTransaction transaction,
        string statementSql,
        NpgsqlParameterList parameters,
        int timeoutSec,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var savepointName = DapperGuidGenerator.CreateSavepointName();
        var combinedSql = $"SAVEPOINT {savepointName}; {statementSql} RELEASE SAVEPOINT {savepointName};";

        try
        {
            await ExecutePlainNonQueryAsync(connection, transaction, combinedSql, parameters, timeoutSec, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is OperationCanceledException && !ContainsPostgresException(ex))
        {
            if (await IsPostgresTransactionAbortedAsync(connection, transaction, timeoutSec).ConfigureAwait(false))
            {
                await TryRollbackAndReleaseSavepointAsync(connection, transaction, savepointName, timeoutSec)
                    .ConfigureAwait(false);
            }

            throw;
        }
        catch
        {
            await TryRollbackAndReleaseSavepointAsync(connection, transaction, savepointName, timeoutSec)
                .ConfigureAwait(false);
            throw;
        }
    }

    private static async Task ExecuteInSavepointAsync(
        DbConnection connection,
        DbTransaction transaction,
        int timeoutSec,
        Func<Task> action,
        CancellationToken cancellationToken)
    {
        var savepointName = DapperGuidGenerator.CreateSavepointName();

        await ExecutePlainNonQueryAsync(
            connection,
            transaction,
            $"SAVEPOINT {savepointName};",
            parameters: null,
            timeoutSec,
            cancellationToken).ConfigureAwait(false);

        try
        {
            await action().ConfigureAwait(false);
        }
        catch
        {
            await TryRollbackAndReleaseSavepointAsync(connection, transaction, savepointName, timeoutSec)
                .ConfigureAwait(false);
            throw;
        }

        await ExecutePlainNonQueryAsync(
            connection,
            transaction,
            $"RELEASE SAVEPOINT {savepointName};",
            parameters: null,
            timeoutSec,
            CancellationToken.None).ConfigureAwait(false);
    }

    private static async Task TryRollbackAndReleaseSavepointAsync(
        DbConnection connection,
        DbTransaction transaction,
        string savepointName,
        int timeoutSec)
    {
        try
        {
            await ExecutePlainNonQueryAsync(
                connection,
                transaction,
                $"ROLLBACK TO SAVEPOINT {savepointName}; RELEASE SAVEPOINT {savepointName};",
                parameters: null,
                timeoutSec,
                CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // Best-effort savepoint rollback; let original exception propagate.
        }
    }

    private static async Task RecoverUnconfirmedMultiChunkSavepointAsync(
        DbConnection connection,
        DbTransaction transaction,
        string qSchema,
        Guid firstMessageId,
        string savepointName,
        int timeoutSec)
    {
        // When an unconfirmed OperationCanceledException (without PostgresException) occurs on Chunk 0,
        // roll back the savepoint only if the transaction entered 25P02 or Chunk 0 already inserted its
        // OutboxMessages row on the server (avoiding 3B001 on pre-send cancel and preventing orphaned rows).
        if (await IsPostgresTransactionAbortedAsync(connection, transaction, timeoutSec).ConfigureAwait(false)
            || await IsOutboxMessagePresentAsync(connection, transaction, qSchema, firstMessageId, timeoutSec).ConfigureAwait(false))
        {
            await TryRollbackAndReleaseSavepointAsync(connection, transaction, savepointName, timeoutSec)
                .ConfigureAwait(false);
        }
    }

    private static async Task<bool> IsOutboxMessagePresentAsync(
        DbConnection connection,
        DbTransaction transaction,
        string qSchema,
        Guid messageId,
        int timeoutSec)
    {
        try
        {
            var cmd = connection.CreateCommand();
            await using (cmd.ConfigureAwait(false))
            {
                cmd.Transaction = transaction;
                cmd.CommandTimeout = timeoutSec;
                cmd.CommandText = $"""SELECT 1 FROM {qSchema}."OutboxMessages" WHERE "Id" = @id LIMIT 1;""";
                var param = cmd.CreateParameter();
                param.ParameterName = "@id";
                param.DbType = DbType.Guid;
                param.Value = messageId;
                cmd.Parameters.Add(param);

                var result = await cmd.ExecuteScalarAsync(CancellationToken.None).ConfigureAwait(false);
                return result is not null and not DBNull;
            }
        }
        catch (PostgresException ex) when (string.Equals(ex.SqlState, "25P02", StringComparison.Ordinal))
        {
            return true;
        }
        catch
        {
            // Non-25P02 probe failure (e.g., broken/closed connection or transient I/O error): return false so we do not
            // issue ROLLBACK TO SAVEPOINT when savepoint creation is unconfirmed or the connection is unusable; the outer
            // enqueue exception still propagates to roll back the caller's transaction.
            return false;
        }
    }

    private static async Task<bool> IsPostgresTransactionAbortedAsync(
        DbConnection connection,
        DbTransaction transaction,
        int timeoutSec)
    {
        try
        {
            await connection.ExecuteScalarAsync<int>(new CommandDefinition(
                "SELECT 1;",
                transaction: transaction,
                commandTimeout: timeoutSec,
                cancellationToken: CancellationToken.None)).ConfigureAwait(false);
            return false;
        }
        catch (PostgresException ex) when (string.Equals(ex.SqlState, "25P02", StringComparison.Ordinal))
        {
            return true;
        }
        catch
        {
            return false;
        }
    }

    private static bool ContainsPostgresException(Exception ex)
    {
        for (Exception? current = ex; current is not null; current = current.InnerException)
        {
            if (current is PostgresException)
            {
                return true;
            }
        }

        return false;
    }

    private static NpgsqlParameterList BuildSingleMessageParameters(OutboxMessageRecord message, int extraCapacity)
    {
        var dp = new NpgsqlParameterList(13 + extraCapacity);
        dp.AddUuid("@Id", message.Id);
        dp.AddText("@MessageId", message.MessageId);
        dp.AddText("@MessageType", message.MessageType);
        dp.AddInteger("@SchemaVersion", message.SchemaVersion);
        dp.AddText("@ContentType", message.ContentType);
        dp.AddText("@Payload", message.PayloadText);
        dp.AddText("@Headers", message.HeadersJson);
        dp.AddTimestampTz("@CreatedAtUtc", DapperEnvelopeMapper.EnsureUtc(message.CreatedAtUtc));
        dp.AddText("@CorrelationId", message.CorrelationId);
        dp.AddText("@CausationId", message.CausationId);
        dp.AddText("@TraceParent", message.TraceParent);
        dp.AddText("@TenantId", message.TenantId);
        dp.AddText("@PartitionKey", message.PartitionKey);
        return dp;
    }

    private static void ValidateMessage(OutboxMessageRecord m)
    {
        DapperSchemaValidation.ValidateRequiredMaxLength(m.MessageId, DapperSchemaValidation.MaxMessageIdLength, nameof(m.MessageId));
        DapperSchemaValidation.ValidateRequiredMaxLength(m.MessageType, DapperSchemaValidation.MaxMessageTypeLength, nameof(m.MessageType));
        DapperSchemaValidation.ValidateRequiredMaxLength(m.ContentType, DapperSchemaValidation.MaxContentTypeLength, nameof(m.ContentType));
        DapperSchemaValidation.ValidateOptionalMaxLength(m.CorrelationId, DapperSchemaValidation.MaxCorrelationIdLength, nameof(m.CorrelationId));
        DapperSchemaValidation.ValidateOptionalMaxLength(m.CausationId, DapperSchemaValidation.MaxCausationIdLength, nameof(m.CausationId));
        DapperSchemaValidation.ValidateOptionalMaxLength(m.TraceParent, DapperSchemaValidation.MaxTraceParentLength, nameof(m.TraceParent));
        DapperSchemaValidation.ValidateOptionalMaxLength(m.TenantId, DapperSchemaValidation.MaxTenantIdLength, nameof(m.TenantId));
        DapperSchemaValidation.ValidateOptionalMaxLength(m.PartitionKey, DapperSchemaValidation.MaxPartitionKeyLength, nameof(m.PartitionKey));
    }

    private static void ValidateMessages(IReadOnlyList<OutboxMessageRecord> messages)
    {
        for (var i = 0; i < messages.Count; i++)
        {
            ValidateMessage(messages[i]);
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

    private static TimeSpan ClampHistoryAge(TimeSpan age) =>
        age > MaxPgHistoryAge ? MaxPgHistoryAge : age;

    private static string AddIntervalParameter(NpgsqlParameterList dp, string paramName, TimeSpan duration, bool isNativeNpgsql)
    {
        if (duration <= TimeSpan.Zero)
        {
            if (isNativeNpgsql)
            {
                dp.AddInterval(paramName, TimeSpan.Zero);
                return paramName;
            }

            dp.AddText(paramName, "00:00:00");
            return $"CAST({paramName} AS interval)";
        }

        if (isNativeNpgsql)
        {
            dp.AddInterval(paramName, duration);
            return paramName;
        }

        var microseconds = (long)((duration.Ticks % TimeSpan.TicksPerSecond) / 10L);
        var formatted = string.Create(
            CultureInfo.InvariantCulture,
            $"{duration.Days} days {duration.Hours:00}:{duration.Minutes:00}:{duration.Seconds:00}.{microseconds:000000}");
        dp.AddText(paramName, formatted);
        return $"CAST({paramName} AS interval)";
    }

    private static string[] BuildSuffixes(int count)
    {
        var arr = new string[count];
        for (var i = 0; i < count; i++)
        {
            arr[i] = i.ToString(CultureInfo.InvariantCulture);
        }

        return arr;
    }

    private static string[] BuildPrefixedNames(string prefix, int count)
    {
        var arr = new string[count];
        for (var i = 0; i < count; i++)
        {
            arr[i] = prefix + i.ToString(CultureInfo.InvariantCulture);
        }

        return arr;
    }

    private static Task WriteNullableAsync(
        NpgsqlBinaryImporter writer,
        string? value,
        NpgsqlDbType dbType,
        CancellationToken cancellationToken) =>
        value is null
            ? writer.WriteNullAsync(cancellationToken)
            : writer.WriteAsync(value, dbType, cancellationToken);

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

    private static int ToTimeoutSeconds(TimeSpan timeout) =>
        Math.Max(1, (int)Math.Ceiling(timeout.TotalSeconds));

    private static string LoadEmbeddedScript(string resourceName)
    {
        using var stream = typeof(PostgreSqlDapperPersistenceProvider).Assembly.GetManifestResourceStream(resourceName)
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

    private sealed class RawStatsCountsRow
    {
        public long PendingCount { get; set; }
        public long LeasedCount { get; set; }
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

    private sealed class RawTenantProbe
    {
        public string? TenantId { get; set; }
    }
}
