using System.Data.Common;
using Microsoft.EntityFrameworkCore.Diagnostics;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

/// <summary>
/// Internal <see cref="DbTransactionInterceptor"/> test seam (tech-design-p10 §R10-15) used to verify that
/// <see cref="InboxDuplicateCheck.CheckFirst"/> does not open a database transaction for duplicate deliveries.
/// </summary>
internal sealed class EfCoreTransactionTestInterceptor : DbTransactionInterceptor
{
    private int _transactionStartingCount;
    private int _transactionStartedCount;

    public int TransactionStartingCount => Volatile.Read(ref _transactionStartingCount);

    public int TransactionStartedCount => Volatile.Read(ref _transactionStartedCount);

    public Action? OnTransactionStarting { get; set; }

    public void Reset()
    {
        Interlocked.Exchange(ref _transactionStartingCount, 0);
        Interlocked.Exchange(ref _transactionStartedCount, 0);
    }

    public override InterceptionResult<DbTransaction> TransactionStarting(
        DbConnection connection,
        TransactionStartingEventData eventData,
        InterceptionResult<DbTransaction> result)
    {
        Interlocked.Increment(ref _transactionStartingCount);
        OnTransactionStarting?.Invoke();
        return base.TransactionStarting(connection, eventData, result);
    }

    public override ValueTask<InterceptionResult<DbTransaction>> TransactionStartingAsync(
        DbConnection connection,
        TransactionStartingEventData eventData,
        InterceptionResult<DbTransaction> result,
        CancellationToken cancellationToken = default)
    {
        Interlocked.Increment(ref _transactionStartingCount);
        OnTransactionStarting?.Invoke();
        return base.TransactionStartingAsync(connection, eventData, result, cancellationToken);
    }

    public override DbTransaction TransactionStarted(
        DbConnection connection,
        TransactionEndEventData eventData,
        DbTransaction result)
    {
        Interlocked.Increment(ref _transactionStartedCount);
        return base.TransactionStarted(connection, eventData, result);
    }

    public override ValueTask<DbTransaction> TransactionStartedAsync(
        DbConnection connection,
        TransactionEndEventData eventData,
        DbTransaction result,
        CancellationToken cancellationToken = default)
    {
        Interlocked.Increment(ref _transactionStartedCount);
        return base.TransactionStartedAsync(connection, eventData, result, cancellationToken);
    }
}
