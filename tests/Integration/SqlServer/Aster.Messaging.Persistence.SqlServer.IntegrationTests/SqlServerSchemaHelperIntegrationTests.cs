using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

[Collection(SqlServerTestGroup.Name)]
public sealed class SqlServerSchemaHelperIntegrationTests(SqlServerContainerFixture fixture)
{
    [Fact]
    public async Task AddAsterSqlServerMessagingSchema_AndMigrator_AppliesAllMigrationsCleanly()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: false);

        var services = new ServiceCollection();
        services.AddAsterSqlServerMessagingSchema(db.ConnectionString);
        await using var sp = services.BuildServiceProvider();

        await AsterSqlServerMessagingSchemaMigrator.MigrateAsync(sp);

        await using var scope = sp.CreateAsyncScope();
        var ctx = scope.ServiceProvider.GetRequiredService<AsterMessagingSchemaDbContext>();
        Assert.Empty(await ctx.Database.GetPendingMigrationsAsync());
#if NET9_0_OR_GREATER
        Assert.False(ctx.Database.HasPendingModelChanges());
#endif

        await using var conn = new SqlConnection(db.ConnectionString);
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT MigrationId FROM [messaging].[__EFMigrationsHistory] ORDER BY MigrationId;";
        var applied = new List<string>();
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            applied.Add(reader.GetString(0));
        }

        Assert.Contains(applied, id => id.EndsWith("_InitialMessagingSchema", StringComparison.Ordinal));
        Assert.Contains(applied, id => id.EndsWith("_AddOutboxDeliverySequence", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ObsoleteSchemaHelpers_ForwardAndApplyMigrationsCleanly()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: false);

        var services = new ServiceCollection();
#pragma warning disable CS0618
        services.AddAsterMessagingSchema(db.ConnectionString);
#pragma warning restore CS0618
        await using var sp = services.BuildServiceProvider();

#pragma warning disable CS0618
        await AsterMessagingSchemaMigrator.MigrateAsync(sp);
#pragma warning restore CS0618

        await using var scope = sp.CreateAsyncScope();
        var ctx = scope.ServiceProvider.GetRequiredService<AsterMessagingSchemaDbContext>();
        Assert.Empty(await ctx.Database.GetPendingMigrationsAsync());
    }
}
