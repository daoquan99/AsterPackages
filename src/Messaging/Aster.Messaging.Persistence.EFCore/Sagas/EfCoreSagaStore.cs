using System.Text;
using System.Text.Json;
using Aster.Messaging.Sagas;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.ChangeTracking;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

internal sealed class SagaStoreOptionsHolder<TDbContext>
    where TDbContext : DbContext
{
    public SagaStoreOptionsHolder(AsterSagaStoreOptions options)
    {
        Schema = options.Schema;
        Sagas = new HashSet<Type>(options.Sagas);
    }

    public string Schema { get; }

    public HashSet<Type> Sagas { get; }
}

internal sealed class EfCoreSagaStore<TDbContext> : ISagaStore
    where TDbContext : DbContext
{
    private const int MaxSagaDataBytes = 1024 * 1024;
    private static readonly JsonSerializerOptions SerializerOptions = new(JsonSerializerDefaults.Web);

    private readonly TDbContext _dbContext;
    private readonly HashSet<Type> _sagas;
    private readonly IDbUniqueViolationClassifier? _uniqueViolationClassifier;
    private readonly TimeProvider _timeProvider;

    public EfCoreSagaStore(
        TDbContext dbContext,
        IEnumerable<SagaStoreOptionsHolder<TDbContext>> optionsHolders,
        IDbUniqueViolationClassifier? uniqueViolationClassifier = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(dbContext);
        ArgumentNullException.ThrowIfNull(optionsHolders);

        _dbContext = dbContext;
        _sagas = new HashSet<Type>();
        foreach (var holder in optionsHolders)
        {
            foreach (var sagaType in holder.Sagas)
            {
                _sagas.Add(sagaType);
            }
        }

        _uniqueViolationClassifier = uniqueViolationClassifier;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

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

        var entity = await _dbContext.Set<SagaStateEntity>()
            .SingleOrDefaultAsync(
                e => e.SagaName == sagaName && e.CorrelationId == correlationId,
                cancellationToken)
            .ConfigureAwait(false);

        if (entity is null)
        {
            return null;
        }

        var data = DeserializeData<TData>(entity.Data);
        DateTimeOffset? completedAtUtc = entity.CompletedAtUtc.HasValue
            ? new DateTimeOffset(DateTime.SpecifyKind(entity.CompletedAtUtc.Value, DateTimeKind.Utc))
            : null;

        return new SagaInstance<TData>(
            entity.SagaName,
            entity.CorrelationId,
            entity.CurrentState,
            data,
            completedAtUtc,
            entity.Version.ToArray(),
            entity.TenantId);
    }

    public async Task Insert<TData>(
        SagaInstance<TData> instance,
        CancellationToken cancellationToken)
        where TData : class
    {
        ArgumentNullException.ThrowIfNull(instance);

        var dataJson = SerializeData(instance.Data);

        var entity = new SagaStateEntity
        {
            SagaName = instance.SagaName,
            CorrelationId = instance.CorrelationId,
            TenantId = instance.TenantId,
            CurrentState = instance.State,
            Data = dataJson,
            CompletedAtUtc = instance.CompletedAtUtc?.UtcDateTime,
            Version = IsPostgreSqlDialect() ? Guid.NewGuid().ToByteArray() : [],
            // Leave CreatedAtUtc and UpdatedAtUtc at default so DB now() / SYSUTCDATETIME() default applies on insert.
        };

        _dbContext.Set<SagaStateEntity>().Add(entity);

        try
        {
            await _dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (DbUpdateException ex) when (IsSagaPrimaryKeyViolation(ex))
        {
            _dbContext.Entry(entity).State = EntityState.Detached;
            throw new SagaConcurrencyException(
                "A saga instance with the same saga name and correlation identifier already exists.",
                ex);
        }
        catch (DbUpdateException)
        {
            _dbContext.Entry(entity).State = EntityState.Detached;
            throw;
        }
    }

    public async Task Update<TData>(
        SagaInstance<TData> instance,
        CancellationToken cancellationToken)
        where TData : class
    {
        ArgumentNullException.ThrowIfNull(instance);

        // Validate payload size before mutating any tracked entity or touching the database.
        var dataJson = SerializeData(instance.Data);

        var entry = FindTrackedEntry(instance.SagaName, instance.CorrelationId);
        var isDetached = entry is null;
        if (entry is null)
        {
            var loaded = await _dbContext.Set<SagaStateEntity>()
                .SingleOrDefaultAsync(
                    e => e.SagaName == instance.SagaName && e.CorrelationId == instance.CorrelationId,
                    cancellationToken)
                .ConfigureAwait(false);

            if (loaded is null)
            {
                throw new SagaConcurrencyException("Saga instance does not exist.");
            }

            entry = _dbContext.Entry(loaded);
        }

        // Metadata consistency check (not authorization); never include tenant values in exceptions or logs.
        // Check tenant before requiring a concurrency token on detached entities so cross-tenant updates are rejected without retry.
        if (!string.Equals(entry.Entity.TenantId, instance.TenantId, StringComparison.Ordinal))
        {
            if (isDetached)
            {
                entry.State = EntityState.Detached;
            }

            throw new MessageRejectedException("Saga tenant does not match.");
        }

        if (isDetached && instance.ConcurrencyToken is null)
        {
            entry.State = EntityState.Detached;
            throw new SagaConcurrencyException(
                "Saga concurrency token is required when updating a detached saga instance.");
        }

        if (instance.ConcurrencyToken is byte[] expectedVersion)
        {
            entry.Property(e => e.Version).OriginalValue = expectedVersion.ToArray();
        }
        else if (instance.ConcurrencyToken is not null)
        {
            if (isDetached)
            {
                entry.State = EntityState.Detached;
            }

            throw new ArgumentException("Invalid saga concurrency token.", nameof(instance));
        }

        var entity = entry.Entity;
        entity.CurrentState = instance.State;
        entity.Data = dataJson;
        entity.CompletedAtUtc = instance.CompletedAtUtc?.UtcDateTime;
        entity.UpdatedAtUtc = _timeProvider.GetUtcNow().UtcDateTime;

        if (IsPostgreSqlDialect())
        {
            // PostgreSQL lacks SQL Server rowversion; rotate an opaque 16-byte token on every save
            // while keeping OriginalValue equal to the caller's expected version for optimistic concurrency.
            entity.Version = Guid.NewGuid().ToByteArray();
            entry.Property(e => e.Version).IsModified = true;
        }

        // Force UPDATE and concurrency verification even when payload, state, and timestamp values match.
        entry.Property(e => e.CurrentState).IsModified = true;
        entry.Property(e => e.Data).IsModified = true;
        entry.Property(e => e.CompletedAtUtc).IsModified = true;
        entry.Property(e => e.UpdatedAtUtc).IsModified = true;

        try
        {
            await _dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (DbUpdateConcurrencyException ex)
        {
            throw new SagaConcurrencyException(
                "Saga concurrency conflict detected while updating saga state.",
                ex);
        }
    }

    private bool IsPostgreSqlDialect()
    {
        var entityType = _dbContext.Model.FindEntityType(typeof(SagaStateEntity));
        return entityType?.FindAnnotation(AsterMessagingModelBuilderExtensions.StoreDialectAnnotationName)?.Value
            is (int)AsterStoreDialect.PostgreSql;
    }

    private EntityEntry<SagaStateEntity>? FindTrackedEntry(string sagaName, string correlationId)
    {
        foreach (var entry in _dbContext.ChangeTracker.Entries<SagaStateEntity>())
        {
            if (entry.State != EntityState.Deleted
                && string.Equals(entry.Entity.SagaName, sagaName, StringComparison.Ordinal)
                && string.Equals(entry.Entity.CorrelationId, correlationId, StringComparison.Ordinal))
            {
                return entry;
            }
        }

        return null;
    }

    private bool IsSagaPrimaryKeyViolation(DbUpdateException ex)
    {
        if (_uniqueViolationClassifier is null)
        {
            return false;
        }

        var involvesSagaEntity = false;
        foreach (var entry in ex.Entries)
        {
            if (entry.Entity is SagaStateEntity)
            {
                involvesSagaEntity = true;
                break;
            }
        }

        return involvesSagaEntity
            && _uniqueViolationClassifier.IsUniqueViolation(ex, SagaEntityConfiguration.SagaPrimaryKeyName);
    }

    private static string SerializeData<TData>(TData data)
        where TData : class
    {
        byte[] utf8Bytes;
        try
        {
            utf8Bytes = JsonSerializer.SerializeToUtf8Bytes(data, SerializerOptions);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            throw new InvalidOperationException("Failed to serialize saga state data.", ex);
        }

        if (utf8Bytes.Length > MaxSagaDataBytes)
        {
            throw new SagaDataTooLargeException(
                $"Serialized saga state data exceeds the maximum allowed size of {MaxSagaDataBytes} UTF-8 bytes.");
        }

        return Encoding.UTF8.GetString(utf8Bytes);
    }

    private static TData DeserializeData<TData>(string json)
        where TData : class
    {
        var data = JsonSerializer.Deserialize<TData>(json, SerializerOptions);
        return data ?? throw new InvalidOperationException("Deserialized saga state data cannot be null.");
    }
}
