namespace Aster.Messaging.Transport.Redis;

/// <summary>
/// Internal test hooks (tech-design-p10 §7.5, §10) for deterministic Redis Streams claim, heartbeat, trim, and DLQ crash testing.
/// </summary>
internal sealed class RedisTestHooks
{
    public Func<string, Task>? BeforeAck { get; set; }

    public Func<Task>? BeforeDeadLetterAdd { get; set; }

    public Action<string>? OnAutoClaim { get; set; }

    public Action<string>? OnHeartbeat { get; set; }

    public Action<int>? OnTrim { get; set; }
}
