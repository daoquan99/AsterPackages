using Aster.Messaging.Persistence.PostgreSql;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Messaging.Persistence.PostgreSql.Tests;

public sealed class PostgreSqlScaffoldTests
{
    [Fact]
    public async Task PostgreSql_ContractsAndTestHooks_AreAccessible_AndStubsThrowPlanned()
    {
        var services = new ServiceCollection();

        var ex1 = Assert.Throws<NotImplementedException>(() =>
            services.AddAsterPostgreSqlOutboxStore("Host=localhost;Database=placeholder;Include Error Detail=false"));
        var ex2 = Assert.Throws<NotImplementedException>(() =>
            services.AddAsterPostgreSqlMessagingSchema("Host=localhost;Database=placeholder;Include Error Detail=false"));
        var ex3 = Assert.Throws<NotImplementedException>(() =>
            new AsterPostgreSqlMessagingSchemaDbContext(new DbContextOptions<AsterPostgreSqlMessagingSchemaDbContext>()));
        var ex4 = await Assert.ThrowsAsync<NotImplementedException>(() =>
            AsterPostgreSqlMessagingSchemaMigrator.MigrateAsync(services.BuildServiceProvider()));

        Assert.Contains("Planned: w3-postgres", ex1.Message, StringComparison.Ordinal);
        Assert.Contains("Planned: w3-postgres", ex2.Message, StringComparison.Ordinal);
        Assert.Contains("Planned: w3-postgres", ex3.Message, StringComparison.Ordinal);
        Assert.Contains("Planned: w3-postgres", ex4.Message, StringComparison.Ordinal);

        var hooks = new PostgreSqlTestHooks
        {
            BeforeClaimCommit = () => Task.CompletedTask,
        };
        Assert.NotNull(hooks.BeforeClaimCommit);
    }
}
