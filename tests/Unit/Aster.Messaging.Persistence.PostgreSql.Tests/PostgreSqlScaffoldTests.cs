using Aster.Messaging.Persistence.PostgreSql;
using Microsoft.EntityFrameworkCore;

namespace Aster.Messaging.Persistence.PostgreSql.Tests;

public sealed class PostgreSqlScaffoldTests
{
    [Fact]
    public void PostgreSql_ContractsAndTestHooks_AreAccessible()
    {
        Assert.NotNull(typeof(AsterPostgreSqlMessagingSchemaDbContext));
        Assert.NotNull(typeof(AsterPostgreSqlMessagingSchemaMigrator));
        Assert.NotNull(typeof(AsterPostgreSqlMessagingServiceCollectionExtensions));

        var hooks = new PostgreSqlTestHooks
        {
            BeforeClaimCommit = () => Task.CompletedTask,
        };
        Assert.NotNull(hooks.BeforeClaimCommit);
    }
}
