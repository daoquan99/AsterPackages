using System.Data.Common;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;

namespace Aster.Messaging.Persistence.EFCore.Tests;

public sealed class Phase10ScaffoldAndOptionsTests
{
    [Fact]
    public void OutboxDispatcherOptions_MaxPublishConcurrency_DefaultsAndValidatesBounds()
    {
        var options = new OutboxDispatcherOptions();
        Assert.Equal(1, options.MaxPublishConcurrency);

        OutboxDispatcher.ValidateOptions(options);

        options.MaxPublishConcurrency = 256;
        OutboxDispatcher.ValidateOptions(options);

        options.MaxPublishConcurrency = 0;
        Assert.Throws<MessagingConfigurationException>(() => OutboxDispatcher.ValidateOptions(options));

        options.MaxPublishConcurrency = -1;
        Assert.Throws<MessagingConfigurationException>(() => OutboxDispatcher.ValidateOptions(options));

        options.MaxPublishConcurrency = 257;
        Assert.Throws<MessagingConfigurationException>(() => OutboxDispatcher.ValidateOptions(options));
    }

    [Fact]
    public void PersistenceAbstractions_And_Hooks_AreVisibleToEfCoreTests()
    {
        var hooks = new OutboxDispatcherTestHooks
        {
            BeforeBatchMark = _ => Task.CompletedTask,
            OnItemStarted = _ => { },
        };

        Assert.NotNull(hooks.BeforeBatchMark);
        Assert.NotNull(hooks.OnItemStarted);
        Assert.NotNull(typeof(IOutboxBatchStore));

        var leaseRef = new OutboxLeaseRef(Guid.NewGuid(), Guid.NewGuid());
        Assert.NotEqual(Guid.Empty, leaseRef.DeliveryId);

        var inboxOpts = new AsterInboxOptions();
        Assert.Equal(InboxDuplicateCheck.InsertFirst, inboxOpts.DuplicateCheck);
        inboxOpts.DuplicateCheck = InboxDuplicateCheck.CheckFirst;
        Assert.Equal(InboxDuplicateCheck.CheckFirst, inboxOpts.DuplicateCheck);
    }

    [Fact]
    public void DialectOverloads_StubsThrowPlannedW3Postgres()
    {
        Assert.Equal(0, (int)AsterStoreDialect.SqlServer);
        Assert.Equal(1, (int)AsterStoreDialect.PostgreSql);

        var modelBuilder = new ModelBuilder();
        var ex1 = Assert.Throws<NotImplementedException>(() => modelBuilder.ConfigureAsterOutboxEntities(AsterStoreDialect.PostgreSql));
        var ex2 = Assert.Throws<NotImplementedException>(() => modelBuilder.ConfigureAsterInboxEntities(AsterStoreDialect.PostgreSql));
        var ex3 = Assert.Throws<NotImplementedException>(() => modelBuilder.ConfigureAsterSagaEntities(AsterStoreDialect.PostgreSql));

        Assert.Contains("Planned: w3-postgres", ex1.Message, StringComparison.Ordinal);
        Assert.Contains("Planned: w3-postgres", ex2.Message, StringComparison.Ordinal);
        Assert.Contains("Planned: w3-postgres", ex3.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void EfCoreTransactionTestInterceptor_IsDbTransactionInterceptor_AndResetsCleanly()
    {
        var interceptor = new EfCoreTransactionTestInterceptor();
        Assert.IsAssignableFrom<DbTransactionInterceptor>(interceptor);
        Assert.Equal(0, interceptor.TransactionStartingCount);
        Assert.Equal(0, interceptor.TransactionStartedCount);

        interceptor.Reset();
        Assert.Equal(0, interceptor.TransactionStartingCount);
        Assert.Equal(0, interceptor.TransactionStartedCount);
    }
}
