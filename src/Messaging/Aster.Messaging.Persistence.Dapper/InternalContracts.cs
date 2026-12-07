using System.Data.Common;
using Aster.Messaging.Persistence;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Persistence.Dapper;

internal interface IDapperPersistenceProvider
{
    string ProviderName { get; }

    void ValidateSchemaName(string? schema, List<string> errors);

    DbConnection CreateConnection(IServiceProvider serviceProvider, AsterDapperMessagingOptions options, ILogger logger);

    bool IsTransientConflict(Exception exception);

    bool SupportsBulkInsert(DbConnection connection, DbTransaction transaction);

    Task EnsureSchemaAsync(DbConnection connection, string schema, TimeSpan commandTimeout, CancellationToken cancellationToken);

    Task<IReadOnlyList<string>> ValidateStartupSchemaAsync(
        DbConnection connection,
        string schema,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task EnqueueSingleAsync(
        DbConnection connection,
        DbTransaction transaction,
        string schema,
        OutboxMessageRecord message,
        IReadOnlyList<OutboxDeliveryRecord> deliveries,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task EnqueueSingleDeliveryAsync(
        DbConnection connection,
        DbTransaction transaction,
        string schema,
        OutboxMessageRecord message,
        OutboxDeliveryRecord delivery,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken) =>
        EnqueueSingleAsync(connection, transaction, schema, message, [delivery], commandTimeout, cancellationToken);

    Task EnqueueBatchMultiRowAsync(
        DbConnection connection,
        DbTransaction transaction,
        string schema,
        IReadOnlyList<OutboxMessageRecord> messages,
        IReadOnlyList<OutboxDeliveryRecord> deliveries,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task<bool> BulkInsertBatchAsync(
        DbConnection connection,
        DbTransaction transaction,
        string schema,
        IReadOnlyList<OutboxMessageRecord> messages,
        IReadOnlyList<OutboxDeliveryRecord> deliveries,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task<IReadOnlyList<ClaimedOutboxDelivery>> ClaimAsync(
        DbConnection connection,
        string schema,
        int batchSize,
        TimeSpan leaseDuration,
        IReadOnlyCollection<string> transportNames,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task<bool> MarkPublishedAsync(
        DbConnection connection,
        string schema,
        Guid deliveryId,
        Guid leaseToken,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task<IReadOnlyList<Guid>> MarkPublishedBatchAsync(
        DbConnection connection,
        string schema,
        IReadOnlyList<OutboxLeaseRef> deliveries,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task<bool> RescheduleAsync(
        DbConnection connection,
        string schema,
        Guid deliveryId,
        Guid leaseToken,
        TimeSpan delay,
        string error,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task<bool> MarkDeadLetteredAsync(
        DbConnection connection,
        string schema,
        Guid deliveryId,
        Guid leaseToken,
        string error,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task<bool> ReleaseLeaseAsync(
        DbConnection connection,
        string schema,
        Guid deliveryId,
        Guid leaseToken,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task<OutboxStatistics> GetStatisticsAsync(
        DbConnection connection,
        string schema,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task<IReadOnlyList<OutboxDeadLetteredDelivery>> GetDeadLetteredAsync(
        DbConnection connection,
        string schema,
        int maxCount,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task<int> ReplayAsync(
        DbConnection connection,
        string schema,
        IReadOnlyCollection<Guid> deliveryIds,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task<bool> CancelScheduledAsync(
        DbConnection connection,
        string schema,
        string messageId,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task<int> DeletePublishedOutboxOlderThanAsync(
        DbConnection connection,
        string schema,
        TimeSpan age,
        int batchSize,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task<int> DeleteProcessedInboxOlderThanAsync(
        DbConnection connection,
        string schema,
        TimeSpan age,
        int batchSize,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task<int> DeleteCompletedSagasOlderThanAsync(
        DbConnection connection,
        string schema,
        TimeSpan age,
        int batchSize,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task<bool> TryInsertInboxFirstAsync(
        DbConnection connection,
        DbTransaction transaction,
        string schema,
        InboxInsertRecord record,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task<bool> ExistsInboxAsync(
        DbConnection connection,
        DbTransaction? transaction,
        string schema,
        string consumerName,
        string transportName,
        string messageId,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task<RawSagaRow?> LoadSagaAsync(
        DbConnection connection,
        DbTransaction? transaction,
        string schema,
        string sagaName,
        string correlationId,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task InsertSagaAsync(
        DbConnection connection,
        DbTransaction? transaction,
        string schema,
        RawSagaInsertRecord record,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);

    Task<SagaUpdateOutcome> UpdateSagaAsync(
        DbConnection connection,
        DbTransaction? transaction,
        string schema,
        RawSagaUpdateRecord record,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken);
}

internal sealed class DapperProviderMarker(string providerName)
{
    public string ProviderName { get; } = providerName;
}

internal sealed record OutboxMessageRecord(
    Guid Id,
    string MessageId,
    string MessageType,
    int SchemaVersion,
    string ContentType,
    DateTime CreatedAtUtc,
    string? CorrelationId,
    string? CausationId,
    string? TraceParent,
    string? TenantId,
    string? PartitionKey,
    string HeadersJson,
    string PayloadText);

internal sealed record OutboxDeliveryRecord(
    Guid Id,
    Guid OutboxMessageId,
    string TransportName,
    string Destination,
    string? RoutingKey,
    byte Status,
    int AttemptCount,
    DateTime? ScheduledNextAttemptAtUtc);

internal sealed record InboxInsertRecord(
    string ConsumerName,
    string TransportName,
    string MessageId,
    string MessageType,
    DateTime ProcessedAtUtc);

internal sealed class RawSagaRow
{
    public string CurrentState { get; set; } = string.Empty;
    public string Data { get; set; } = string.Empty;
    public DateTime? CompletedAtUtc { get; set; }
    public byte[] Version { get; set; } = [];
    public string? TenantId { get; set; }
}

internal sealed record RawSagaInsertRecord(
    string SagaName,
    string CorrelationId,
    string CurrentState,
    string DataJson,
    string? TenantId,
    DateTime? CompletedAtUtc,
    DateTime UtcNow);

internal sealed record RawSagaUpdateRecord(
    string SagaName,
    string CorrelationId,
    string CurrentState,
    string DataJson,
    string? TenantId,
    DateTime? CompletedAtUtc,
    DateTime UtcNow,
    byte[] ExpectedVersion);

internal enum SagaUpdateOutcome
{
    Updated = 0,
    TenantMismatch = 1,
    ConcurrencyConflict = 2,
}

internal sealed class DapperConsumeSessionState(DbConnection connection, DbTransaction transaction)
{
    public DbConnection Connection { get; } = connection;
    public DbTransaction Transaction { get; } = transaction;
}

internal static class DapperConsumeSessionAmbient
{
    private static readonly AsyncLocal<DapperConsumeSessionState?> CurrentState = new();

    public static DapperConsumeSessionState? Current => CurrentState.Value;

    public static IDisposable Push(DapperConsumeSessionState state, DapperConsumeSession? scopedSession)
    {
        var previous = CurrentState.Value;
        CurrentState.Value = state;
        scopedSession?.Attach(state);
        return new Scope(previous, scopedSession);
    }

    private sealed class Scope(DapperConsumeSessionState? previous, DapperConsumeSession? scopedSession) : IDisposable
    {
        public void Dispose()
        {
            CurrentState.Value = previous;
            if (previous is null)
            {
                scopedSession?.Detach();
            }
            else
            {
                scopedSession?.Attach(previous);
            }
        }
    }
}

internal sealed class DapperConsumeSession : IDapperConsumeSession
{
    private DapperConsumeSessionState? _state;

    public bool IsActive => (_state ?? DapperConsumeSessionAmbient.Current) is not null;

    public DbConnection? Connection => (_state ?? DapperConsumeSessionAmbient.Current)?.Connection;

    public DbTransaction? Transaction => (_state ?? DapperConsumeSessionAmbient.Current)?.Transaction;

    internal void Attach(DapperConsumeSessionState state) => _state = state;

    internal void Detach() => _state = null;
}
