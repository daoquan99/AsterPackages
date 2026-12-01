namespace Aster.Messaging.Persistence.PostgreSql;

/// <summary>
/// Internal test hooks (tech-design-p10 §10) for deterministic PostgreSQL contention and lease-race testing.
/// </summary>
internal sealed class PostgreSqlTestHooks
{
    public Func<Task>? BeforeClaimCommit { get; set; }
}
