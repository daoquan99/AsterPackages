using System.Collections.Frozen;
using System.Data.Common;
using System.Text;
using System.Text.Json;
using Aster.Messaging.Sagas;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Aster.Messaging.Persistence.Dapper;

internal sealed class DapperSagaStore(
    IServiceProvider serviceProvider,
    IDapperPersistenceProvider provider,
    IOptions<AsterDapperMessagingOptions> messagingOptions,
    IOptions<AsterDapperSagaStoreOptions> sagaOptions,
    TimeProvider timeProvider,
    ILogger<DapperSagaStore> logger) : ISagaStore
{
    public const int MaxSagaDataBytes = 1024 * 1024;
    private static readonly JsonSerializerOptions WebJsonOptions = new(JsonSerializerDefaults.Web);

    private readonly AsterDapperMessagingOptions _messagingOptions = messagingOptions.Value;
    private readonly FrozenSet<Type> _sagas = sagaOptions.Value.Sagas.ToFrozenSet();

    public bool CanStore(Type sagaType)
    {
        ArgumentNullException.ThrowIfNull(sagaType);
        return _sagas.Contains(sagaType);
    }

    public async Task<SagaInstance<TData>?> Load<TData>(
        string sagaName,
        string correlationId,
        CancellationToken cancellationToken)
        where TData : class
    {
        ArgumentException.ThrowIfNullOrEmpty(sagaName);
        ArgumentException.ThrowIfNullOrEmpty(correlationId);
        cancellationToken.ThrowIfCancellationRequested();

        return await WithConnectionAsync(
            async (conn, tx, ct) =>
            {
                var row = await provider.LoadSagaAsync(
                    conn,
                    tx,
                    _messagingOptions.Schema,
                    sagaName,
                    correlationId,
                    _messagingOptions.CommandTimeout,
                    ct).ConfigureAwait(false);

                if (row is null)
                {
                    return null;
                }

                var data = JsonSerializer.Deserialize<TData>(row.Data, WebJsonOptions)
                    ?? throw new InvalidOperationException($"Deserialized saga data for '{sagaName}' was null.");

                DateTimeOffset? completedAtUtc = row.CompletedAtUtc.HasValue
                    ? DapperEnvelopeMapper.EnsureUtcOffset(row.CompletedAtUtc.Value)
                    : null;

                return new SagaInstance<TData>(
                    sagaName,
                    correlationId,
                    row.CurrentState,
                    data,
                    completedAtUtc,
                    row.Version,
                    row.TenantId);
            },
            cancellationToken).ConfigureAwait(false);
    }

    public async Task Insert<TData>(SagaInstance<TData> instance, CancellationToken cancellationToken)
        where TData : class
    {
        ArgumentNullException.ThrowIfNull(instance);
        cancellationToken.ThrowIfCancellationRequested();

        var dataJson = SerializeAndValidateSize(instance.Data);
        ValidateLengths(instance.SagaName, instance.CorrelationId, instance.State, instance.TenantId);

        var utcNow = timeProvider.GetUtcNow().UtcDateTime;
        var record = new RawSagaInsertRecord(
            instance.SagaName,
            instance.CorrelationId,
            instance.State,
            dataJson,
            instance.TenantId,
            instance.CompletedAtUtc?.UtcDateTime,
            utcNow);

        await WithConnectionAsync(
            async (conn, tx, ct) =>
            {
                await provider.InsertSagaAsync(
                    conn,
                    tx,
                    _messagingOptions.Schema,
                    record,
                    _messagingOptions.CommandTimeout,
                    ct).ConfigureAwait(false);
                return true;
            },
            cancellationToken).ConfigureAwait(false);
    }

    public async Task Update<TData>(SagaInstance<TData> instance, CancellationToken cancellationToken)
        where TData : class
    {
        ArgumentNullException.ThrowIfNull(instance);
        cancellationToken.ThrowIfCancellationRequested();

        var dataJson = SerializeAndValidateSize(instance.Data);
        ValidateLengths(instance.SagaName, instance.CorrelationId, instance.State, instance.TenantId);

        if (instance.ConcurrencyToken is not byte[] expectedVersion || expectedVersion.Length == 0)
        {
            throw new SagaConcurrencyException(
                $"Saga '{instance.SagaName}' does not carry a valid concurrency token.");
        }

        var utcNow = timeProvider.GetUtcNow().UtcDateTime;
        var record = new RawSagaUpdateRecord(
            instance.SagaName,
            instance.CorrelationId,
            instance.State,
            dataJson,
            instance.TenantId,
            instance.CompletedAtUtc?.UtcDateTime,
            utcNow,
            expectedVersion);

        var outcome = await WithConnectionAsync(
            (conn, tx, ct) => provider.UpdateSagaAsync(
                conn,
                tx,
                _messagingOptions.Schema,
                record,
                _messagingOptions.CommandTimeout,
                ct),
            cancellationToken).ConfigureAwait(false);

        switch (outcome)
        {
            case SagaUpdateOutcome.Updated:
                return;
            case SagaUpdateOutcome.TenantMismatch:
                throw new MessageRejectedException(
                    $"Tenant mismatch updating saga '{instance.SagaName}' for correlation ID.");
            case SagaUpdateOutcome.ConcurrencyConflict:
            default:
                throw new SagaConcurrencyException(
                    $"Optimistic concurrency conflict updating saga '{instance.SagaName}'.");
        }
    }

    private async Task<T> WithConnectionAsync<T>(
        Func<DbConnection, DbTransaction?, CancellationToken, Task<T>> action,
        CancellationToken cancellationToken)
    {
        var ambient = DapperConsumeSessionAmbient.Current;
        if (ambient is not null)
        {
            return await action(ambient.Connection, ambient.Transaction, cancellationToken).ConfigureAwait(false);
        }

        var connection = provider.CreateConnection(serviceProvider, _messagingOptions, logger);
        await using (connection.ConfigureAwait(false))
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            return await action(connection, null, cancellationToken).ConfigureAwait(false);
        }
    }

    private static string SerializeAndValidateSize<TData>(TData data)
    {
        var json = JsonSerializer.Serialize(data, WebJsonOptions);
        var byteCount = Encoding.UTF8.GetByteCount(json);
        if (byteCount > MaxSagaDataBytes)
        {
            throw new SagaDataTooLargeException(
                $"Serialized saga state ({byteCount} UTF-8 bytes) exceeds the 1 MiB ({MaxSagaDataBytes} bytes) limit.");
        }

        return json;
    }

    private static void ValidateLengths(string sagaName, string correlationId, string state, string? tenantId)
    {
        if (string.IsNullOrEmpty(sagaName) || sagaName.Length > 200)
        {
            throw new ArgumentException("SagaName must be 1 to 200 characters.", nameof(sagaName));
        }

        if (string.IsNullOrEmpty(correlationId) || correlationId.Length > 128)
        {
            throw new ArgumentException("CorrelationId must be 1 to 128 characters.", nameof(correlationId));
        }

        if (string.IsNullOrEmpty(state) || state.Length > 128)
        {
            throw new ArgumentException("State must be 1 to 128 characters.", nameof(state));
        }

        if (tenantId is not null && tenantId.Length > 128)
        {
            throw new ArgumentException("TenantId cannot exceed 128 characters.", nameof(tenantId));
        }
    }
}
