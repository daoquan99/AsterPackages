using System.ComponentModel;
using System.Reflection;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Messaging.Persistence.EFCore.Tests;

public sealed class SqlServerSchemaHelperNamingTests
{
    private const string SafeTestConnectionString =
        "Server=localhost,1433;Database=aster_test;User Id=sa;Password=TestOnly_Placeholder_Password_123!;Encrypt=False;";

    [Fact]
    public void AddAsterSqlServerMessagingSchema_RegistersDbContextAndClassifier()
    {
        var services = new ServiceCollection();
        services.AddAsterSqlServerMessagingSchema(SafeTestConnectionString);

        Assert.Contains(services, d => d.ServiceType == typeof(AsterMessagingSchemaDbContext));
        Assert.Contains(services, d => d.ServiceType == typeof(IDbUniqueViolationClassifier));

        using var sp = services.BuildServiceProvider();
        using var scope = sp.CreateScope();
        var ctx = scope.ServiceProvider.GetRequiredService<AsterMessagingSchemaDbContext>();
        Assert.NotNull(ctx);
        Assert.Equal(
            typeof(AsterMessagingSchemaDbContext).Assembly.GetName().Name,
            ctx.GetService<IMigrationsAssembly>().Assembly.GetName().Name);
    }

    [Fact]
    public void AddAsterSqlServerMessagingSchema_InvalidSchemaOrConnectionString_ThrowsWithoutLeakingSecrets()
    {
        var services = new ServiceCollection();

        Assert.Throws<ArgumentException>(() =>
            services.AddAsterSqlServerMessagingSchema(SafeTestConnectionString, "bad-schema"));

        var badConn = "Server=secret-host.internal;Database=secret_db;User Id=admin;Password=PLACEHOLDER_TEST_SECRET_999!;InvalidKey====";
        var ex = Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterSqlServerMessagingSchema(badConn));
        Assert.DoesNotContain("PLACEHOLDER_TEST_SECRET_999", ex.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain("secret-host.internal", ex.ToString(), StringComparison.Ordinal);

        var missingServerConn = "Database=secret_db;Password=PLACEHOLDER_TEST_SECRET_999!;";
        var exMissing = Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterSqlServerMessagingSchema(missingServerConn));
        Assert.DoesNotContain("PLACEHOLDER_TEST_SECRET_999", exMissing.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task AsterSqlServerMessagingSchemaMigrator_ValidatesArgumentsAndSchema()
    {
        await Assert.ThrowsAsync<ArgumentNullException>(() =>
            AsterSqlServerMessagingSchemaMigrator.MigrateAsync(null!));

        var services = new ServiceCollection();
        services.AddAsterSqlServerMessagingSchema(SafeTestConnectionString, schema: "custom_schema");
        await using var sp = services.BuildServiceProvider();

        await Assert.ThrowsAsync<NotSupportedException>(() =>
            AsterSqlServerMessagingSchemaMigrator.MigrateAsync(sp));
    }

    [Fact]
    public void ObsoleteAliases_AreAnnotated_AndForwardEquivalently()
    {
        var extType = typeof(AsterSqlServerMessagingServiceCollectionExtensions);
        var oldAddMethod = extType.GetMethod(nameof(AsterSqlServerMessagingServiceCollectionExtensions.AddAsterMessagingSchema))!;
        Assert.NotNull(oldAddMethod);

        var addObsolete = oldAddMethod.GetCustomAttribute<ObsoleteAttribute>();
        Assert.NotNull(addObsolete);
        Assert.False(addObsolete!.IsError);
        Assert.Contains("AddAsterSqlServerMessagingSchema", addObsolete.Message, StringComparison.Ordinal);
        Assert.Contains("2.0", addObsolete.Message, StringComparison.Ordinal);

        var addBrowsable = oldAddMethod.GetCustomAttribute<EditorBrowsableAttribute>();
        Assert.NotNull(addBrowsable);
        Assert.Equal(EditorBrowsableState.Never, addBrowsable!.State);

#pragma warning disable CS0618
        var oldMigratorType = typeof(AsterMessagingSchemaMigrator);
#pragma warning restore CS0618
        var migratorObsolete = oldMigratorType.GetCustomAttribute<ObsoleteAttribute>();
        Assert.NotNull(migratorObsolete);
        Assert.False(migratorObsolete!.IsError);
        Assert.Contains("AsterSqlServerMessagingSchemaMigrator", migratorObsolete.Message, StringComparison.Ordinal);
        Assert.Contains("2.0", migratorObsolete.Message, StringComparison.Ordinal);

        var migratorBrowsable = oldMigratorType.GetCustomAttribute<EditorBrowsableAttribute>();
        Assert.NotNull(migratorBrowsable);
        Assert.Equal(EditorBrowsableState.Never, migratorBrowsable!.State);

        var services = new ServiceCollection();
#pragma warning disable CS0618
        services.AddAsterMessagingSchema(SafeTestConnectionString);
#pragma warning restore CS0618
        Assert.Contains(services, d => d.ServiceType == typeof(AsterMessagingSchemaDbContext));
    }

    [Fact]
    public void SqlServerMigrationsAndSnapshot_AllBindToAsterMessagingSchemaDbContext()
    {
        var asm = typeof(AsterMessagingSchemaDbContext).Assembly;
        var migrationTypes = asm.GetTypes()
            .Where(t => typeof(Migration).IsAssignableFrom(t) && !t.IsAbstract)
            .ToArray();

        Assert.NotEmpty(migrationTypes);
        foreach (var migrationType in migrationTypes)
        {
            var dbContextAttr = migrationType.GetCustomAttribute<DbContextAttribute>();
            Assert.NotNull(dbContextAttr);
            Assert.Equal(typeof(AsterMessagingSchemaDbContext), dbContextAttr!.ContextType);
        }

        var snapshotTypes = asm.GetTypes()
            .Where(t => typeof(ModelSnapshot).IsAssignableFrom(t) && !t.IsAbstract)
            .ToArray();

        var snapshotType = Assert.Single(snapshotTypes);
        var snapshotAttr = snapshotType.GetCustomAttribute<DbContextAttribute>();
        Assert.NotNull(snapshotAttr);
        Assert.Equal(typeof(AsterMessagingSchemaDbContext), snapshotAttr!.ContextType);

        var options = new DbContextOptionsBuilder<AsterMessagingSchemaDbContext>()
            .UseSqlServer(SafeTestConnectionString, sql => sql.MigrationsAssembly(asm.GetName().Name))
            .Options;
        using var db = new AsterMessagingSchemaDbContext(options);
        Assert.NotEmpty(db.Database.GetMigrations());
#if NET9_0_OR_GREATER
        Assert.False(db.Database.HasPendingModelChanges());
#endif
    }
}
