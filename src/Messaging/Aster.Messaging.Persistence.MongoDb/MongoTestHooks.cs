namespace Aster.Messaging.Persistence.MongoDb;

/// <summary>
/// Internal test hooks (tech-design-p10 §10) for deterministic MongoDB transaction and claim-round testing.
/// </summary>
internal sealed class MongoTestHooks
{
    public Func<Task>? BeforeCommit { get; set; }

    public Action<int>? OnClaimRound { get; set; }
}
