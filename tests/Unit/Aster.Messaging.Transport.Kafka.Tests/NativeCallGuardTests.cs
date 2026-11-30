using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using Aster.Messaging.Transport.Kafka;
using Confluent.Kafka;

namespace Aster.Messaging.Transport.Kafka.Tests;

/// <summary>
/// The native handle must not be freed while an abandoned blocking call (e.g. GetMetadata awaited via WaitAsync(ct))
/// is still executing inside librdkafka; doing so crashed the test host with an access violation.
/// </summary>
public sealed class NativeCallGuardTests
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(10);

    [SuppressMessage("Performance", "CA1852:Seal internal types", Justification = "DispatchProxy requires an unsealed proxy base class.")]
    private class ProducerProxy : DispatchProxy
    {
        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<DeliveryResult<byte[]?, byte[]>> Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public bool Disposed { get; private set; }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            switch (targetMethod?.Name)
            {
                case nameof(IProducer<byte[]?, byte[]>.ProduceAsync):
                    Entered.TrySetResult();
                    return Release.Task;
                case nameof(IDisposable.Dispose):
                    Disposed = true;
                    return null;
                case nameof(IProducer<byte[]?, byte[]>.Flush):
                    return 0;
                default:
                    throw new NotSupportedException(targetMethod?.Name);
            }
        }
    }

    [Fact]
    public async Task ConfluentProducerPort_Dispose_WaitsForInFlightProduceAsync()
    {
        var inner = DispatchProxy.Create<IProducer<byte[]?, byte[]>, ProducerProxy>();
        var proxy = (ProducerProxy)(object)inner;
        var port = new ConfluentKafkaProducerPort(inner);

        var produceTask = port.ProduceAsync("orders", new Message<byte[]?, byte[]> { Value = "hi"u8.ToArray() });
        await proxy.Entered.Task.WaitAsync(SafetyTimeout);

        var disposeTask = Task.Run(() => port.Dispose());

        // Dispose must NOT free the inner handle while ProduceAsync is still in flight.
        Assert.False(SpinWait.SpinUntil(() => proxy.Disposed, TimeSpan.FromMilliseconds(50)));
        Assert.False(disposeTask.IsCompleted);

        proxy.Release.TrySetResult(new DeliveryResult<byte[]?, byte[]>
        {
            Topic = "orders",
            Partition = 0,
            Offset = 0,
            Status = PersistenceStatus.Persisted,
        });

        await produceTask.WaitAsync(SafetyTimeout);
        await disposeTask.WaitAsync(SafetyTimeout);
        Assert.True(proxy.Disposed);
        await Assert.ThrowsAsync<ObjectDisposedException>(() =>
            port.ProduceAsync("orders", new Message<byte[]?, byte[]> { Value = "after"u8.ToArray() }));
    }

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

    [Fact]
    public async Task BeginDispose_Timeout_DefersDisposeUntilSyncCallReturns()
    {
        var guard = new NativeCallGuard(TimeSpan.Zero);
        var inCall = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim(false);
        var disposedCount = 0;

        var call = Task.Run(() => guard.Run(() =>
        {
            inCall.TrySetResult();
            release.Wait(SafetyTimeout);
            return 99;
        }));
        await inCall.Task.WaitAsync(SafetyTimeout);

        // Timed out immediately while call is still active: must return false and defer callback.
        Assert.False(guard.BeginDispose(() => Interlocked.Increment(ref disposedCount)));
        Assert.Equal(0, Volatile.Read(ref disposedCount));

        // Second Dispose must not schedule a duplicate callback.
        Assert.False(guard.BeginDispose(() => Interlocked.Increment(ref disposedCount)));

        release.Set();
        Assert.Equal(99, await call.WaitAsync(SafetyTimeout));
        Assert.Equal(1, Volatile.Read(ref disposedCount));
    }

    [Fact]
    public async Task BeginDispose_Timeout_DefersDisposeUntilAsyncCallCompletes()
    {
        var guard = new NativeCallGuard(TimeSpan.Zero);
        var tcs = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var disposedCount = 0;

        var call = guard.RunAsync(() => tcs.Task);

        Assert.False(guard.BeginDispose(() => Interlocked.Increment(ref disposedCount)));
        Assert.Equal(0, Volatile.Read(ref disposedCount));

        tcs.TrySetResult(7);
        Assert.Equal(7, await call.WaitAsync(SafetyTimeout));
        Assert.Equal(1, Volatile.Read(ref disposedCount));
    }
}
