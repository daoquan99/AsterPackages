using Aster.Messaging.Persistence.ConformanceTests;
using Aster.Messaging.Persistence.PostgreSql;

namespace Aster.Messaging.Persistence.PostgreSql.IntegrationTests;

public sealed class PostgreSqlScaffoldTests
{
    [Fact]
    public void PostgreSql_TestHooksAndConformanceTypes_AreAccessible()
    {
        Assert.NotNull(typeof(PostgreSqlTestHooks));
        Assert.NotNull(typeof(AsterPostgreSqlMessagingSchemaDbContext));
        Assert.NotNull(typeof(OutboxStoreConformanceTests));
    }
}
