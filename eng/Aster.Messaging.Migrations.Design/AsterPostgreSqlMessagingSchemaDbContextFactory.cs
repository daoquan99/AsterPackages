using Aster.Messaging.Persistence.PostgreSql;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace Aster.Messaging.Migrations.Design;

/// <summary>
/// Design-time factory used exclusively by <c>dotnet ef</c> to scaffold migrations for
/// <see cref="AsterPostgreSqlMessagingSchemaDbContext"/>. Never used at runtime and contains no real credentials.
/// </summary>
internal sealed class AsterPostgreSqlMessagingSchemaDbContextFactory
    : IDesignTimeDbContextFactory<AsterPostgreSqlMessagingSchemaDbContext>
{
    private const string DesignTimePlaceholderConnectionString =
        "Host=localhost;Database=aster_design;Username=postgres;Include Error Detail=false";

    public AsterPostgreSqlMessagingSchemaDbContext CreateDbContext(string[] args)
    {
        var migrationsAssembly = typeof(AsterPostgreSqlMessagingSchemaDbContext).Assembly.GetName().Name;
        var builder = new DbContextOptionsBuilder<AsterPostgreSqlMessagingSchemaDbContext>();
        builder.UseNpgsql(
            DesignTimePlaceholderConnectionString,
            sql => sql.MigrationsHistoryTable("__EFMigrationsHistory", "messaging")
                .MigrationsAssembly(migrationsAssembly));

        return new AsterPostgreSqlMessagingSchemaDbContext(builder.Options);
    }
}
