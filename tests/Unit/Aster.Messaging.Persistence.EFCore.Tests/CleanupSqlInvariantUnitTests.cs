namespace Aster.Messaging.Persistence.EFCore.Tests;

public sealed class CleanupSqlInvariantUnitTests
{
    [Fact]
    public void DeletePublishedSql_UsesNocountCandidateRecheck_WithoutTableHintsOrCreatedAtCutoff()
    {
        var store = new SqlServer.SqlServerMessagingCleanupStore("Server=.;Database=aster_unit_only;Trusted_Connection=True;", "messaging");
        var sql = store.DeletePublishedSql;

        var nocountOnIndex = sql.IndexOf("SET NOCOUNT ON;", StringComparison.Ordinal);
        var insertIndex = sql.IndexOf("INSERT @candidates (Id)", StringComparison.Ordinal);
        var nocountOffIndex = sql.IndexOf("SET NOCOUNT OFF;", StringComparison.Ordinal);
        var deleteIndex = sql.IndexOf("DELETE m", StringComparison.Ordinal);
        var recheckIndex = sql.IndexOf("WHERE NOT EXISTS", deleteIndex, StringComparison.Ordinal);

        Assert.True(nocountOnIndex >= 0);
        Assert.True(insertIndex > nocountOnIndex);
        Assert.True(nocountOffIndex > insertIndex);
        Assert.True(deleteIndex > nocountOffIndex);
        Assert.True(recheckIndex > deleteIndex);

        Assert.DoesNotContain("HOLDLOCK", sql, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("FORCESEEK", sql, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("NO_PERFORMANCE_SPOOL", sql, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("m.CreatedAtUtc < @cutoff", sql, StringComparison.OrdinalIgnoreCase); // Intentionally absent: CreatedAtUtc uses app clock vs DB clock, and age=0 is allowed.
    }
}
