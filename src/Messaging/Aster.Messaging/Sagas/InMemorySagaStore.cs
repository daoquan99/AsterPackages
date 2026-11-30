using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Text.Json;

namespace Aster.Messaging.Sagas;

/// <summary>
/// Process-local in-memory <see cref="ISagaStore"/> for testing and single-process development (tech-design-p6-p9 §4.3).
/// Stores isolated JSON snapshots with optimistic concurrency checks via a monotonic version counter.
/// </summary>
internal sealed class InMemorySagaStore : ISagaStore
{
    public const int MaxSagaDataBytes = 1024 * 1024;
    private static readonly JsonSerializerOptions WebJsonOptions = new(JsonSerializerDefaults.Web);

    private readonly FrozenSet<Type> _sagas;
    private readonly ConcurrentDictionary<SagaKey, StoredSagaRecord> _records = new();

    public InMemorySagaStore(IEnumerable<Type> sagas)
    {
        _sagas = sagas.ToFrozenSet();
    }

    public bool CanStore(Type sagaType)
    {
        ArgumentNullException.ThrowIfNull(sagaType);
        return _sagas.Count == 0 || _sagas.Contains(sagaType);
    }

    public Task<SagaInstance<TData>?> Load<TData>(
        string sagaName,
        string correlationId,
        CancellationToken cancellationToken)
        where TData : class
    {
        ArgumentException.ThrowIfNullOrEmpty(sagaName);
        ArgumentException.ThrowIfNullOrEmpty(correlationId);
        cancellationToken.ThrowIfCancellationRequested();

        var key = new SagaKey(sagaName, correlationId);
        if (!_records.TryGetValue(key, out var record))
        {
            return Task.FromResult<SagaInstance<TData>?>(null);
        }

        var data = JsonSerializer.Deserialize<TData>(record.JsonBytes, WebJsonOptions)
            ?? throw new InvalidOperationException($"Deserialized saga data for '{sagaName}' was null.");

        var instance = new SagaInstance<TData>(
            sagaName,
            correlationId,
            record.State,
            data,
            record.CompletedAtUtc,
            record.Version,
            record.TenantId);

        return Task.FromResult<SagaInstance<TData>?>(instance);
    }

    public Task Insert<TData>(SagaInstance<TData> instance, CancellationToken cancellationToken)
        where TData : class
    {
        ArgumentNullException.ThrowIfNull(instance);
        cancellationToken.ThrowIfCancellationRequested();

        var bytes = SerializeAndValidateSize(instance.Data);
        var key = new SagaKey(instance.SagaName, instance.CorrelationId);
        var record = new StoredSagaRecord(instance.State, bytes, instance.CompletedAtUtc, instance.TenantId, 1L);

        if (!_records.TryAdd(key, record))
        {
            throw new SagaConcurrencyException(
                $"Saga '{instance.SagaName}' with correlation '{instance.CorrelationId}' already exists.");
        }

        return Task.CompletedTask;
    }

    public Task Update<TData>(SagaInstance<TData> instance, CancellationToken cancellationToken)
        where TData : class
    {
        ArgumentNullException.ThrowIfNull(instance);
        cancellationToken.ThrowIfCancellationRequested();

        var bytes = SerializeAndValidateSize(instance.Data);
        if (instance.ConcurrencyToken is not long expectedVersion)
        {
            throw new SagaConcurrencyException(
                $"Saga '{instance.SagaName}' does not carry a valid concurrency token.");
        }

        var key = new SagaKey(instance.SagaName, instance.CorrelationId);
        if (!_records.TryGetValue(key, out var current) || current.Version != expectedVersion)
        {
            throw new SagaConcurrencyException(
                $"Optimistic concurrency conflict updating saga '{instance.SagaName}'.");
        }

        var next = new StoredSagaRecord(
            instance.State,
            bytes,
            instance.CompletedAtUtc,
            instance.TenantId,
            expectedVersion + 1L);

        if (!_records.TryUpdate(key, next, current))
        {
            throw new SagaConcurrencyException(
                $"Optimistic concurrency conflict updating saga '{instance.SagaName}'.");
        }

        return Task.CompletedTask;
    }

    private static byte[] SerializeAndValidateSize<TData>(TData data)
    {
        var bytes = JsonSerializer.SerializeToUtf8Bytes(data, WebJsonOptions);
        if (bytes.Length > MaxSagaDataBytes)
        {
            throw new SagaDataTooLargeException(
                $"Serialized saga state ({bytes.Length} bytes) exceeds the 1 MiB ({MaxSagaDataBytes} bytes) limit.");
        }

        return bytes;
    }

    private readonly record struct SagaKey(string SagaName, string CorrelationId);

    private sealed class StoredSagaRecord(
        string state,
        byte[] jsonBytes,
        DateTimeOffset? completedAtUtc,
        string? tenantId,
        long version)
    {
        public string State { get; } = state;

        public byte[] JsonBytes { get; } = jsonBytes;

        public DateTimeOffset? CompletedAtUtc { get; } = completedAtUtc;

        public string? TenantId { get; } = tenantId;

        public long Version { get; } = version;
    }
}
