using Aster.Messaging.Persistence.SqlServer;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace Aster.Messaging.Migrations.Design;

/// <summary>
/// Design-time factory used exclusively by <c>dotnet ef</c> to scaffold migrations for
/// <see cref="AsterMessagingSchemaDbContext"/>. Never used at runtime and contains no real credentials.
/// </summary>
internal sealed class AsterMessagingSchemaDbContextFactory : IDesignTimeDbContextFactory<AsterMessagingSchemaDbContext>
{
    private const string DesignTimePlaceholderConnectionString = "Server=(design-time);Database=aster_design";

    public AsterMessagingSchemaDbContext CreateDbContext(string[] args)
    {
        var migrationsAssembly = typeof(AsterMessagingSchemaDbContext).Assembly.GetName().Name;
        var builder = new DbContextOptionsBuilder<AsterMessagingSchemaDbContext>();
        builder.UseSqlServer(
            DesignTimePlaceholderConnectionString,
            sql => sql.MigrationsHistoryTable("__EFMigrationsHistory", "messaging")
                .MigrationsAssembly(migrationsAssembly));

        return new AsterMessagingSchemaDbContext(builder.Options);
    }
}
