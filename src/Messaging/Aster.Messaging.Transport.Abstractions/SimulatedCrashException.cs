namespace Aster.Messaging.Transport;

/// <summary>
/// Test-only seam (tech-design-p4-p5 §6.5). When a transport observes this exception while processing a delivery it must
/// neither acknowledge nor dead-letter the message; it negatively acknowledges with requeue so the broker redelivers it,
/// simulating a process crash before ACK. Never thrown by production code paths.
/// </summary>
internal sealed class SimulatedCrashException : Exception
{
    public SimulatedCrashException()
        : base("Simulated crash (test seam).")
    {
    }

    public SimulatedCrashException(string message)
        : base(message)
    {
    }

    public SimulatedCrashException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
