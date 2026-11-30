using Aster.Messaging.Transport.Kafka;

namespace Aster.Messaging.Transport.Kafka.Tests;

/// <summary>
/// The native handle must not be freed while an abandoned blocking call (e.g. GetMetadata awaited via WaitAsync(ct))
/// is still executing inside librdkafka; doing so crashed the test host with an access violation.
/// </summary>
public sealed class NativeCallGuardTests
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task Dispose_WaitsForInFlightNativeCall_ThenRejectsNewCalls()
    {
        var guard = new NativeCallGuard();
        var inCall = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim(false);

        var call = Task.Run(() => guard.Run(() =>
        {
            inCall.TrySetResult();
            release.Wait(SafetyTimeout);
            return 42;
        }));
        await inCall.Task.WaitAsync(SafetyTimeout);

        var callFinished = 0;
        var dispose = Task.Run(() =>
        {
            var drained = guard.BeginDispose();
            return drained && Volatile.Read(ref callFinished) == 1; // dispose returned only after the call left the guard
        });

        // Negative check only (a correct guard can never complete here): give dispose a chance to run past the call.
        Assert.False(SpinWait.SpinUntil(() => dispose.IsCompleted, TimeSpan.FromMilliseconds(50)));

        Volatile.Write(ref callFinished, 1);
        release.Set();
        Assert.Equal(42, await call.WaitAsync(SafetyTimeout));
        Assert.True(await dispose.WaitAsync(SafetyTimeout));
        Assert.Throws<ObjectDisposedException>(() => guard.Run(() => 0));
    }

    [Fact]
    public void Dispose_NoInFlightCalls_ReturnsImmediately()
    {
        var guard = new NativeCallGuard();
        Assert.Equal(1, guard.Run(() => 1));
        Assert.True(guard.BeginDispose());
    }
}
