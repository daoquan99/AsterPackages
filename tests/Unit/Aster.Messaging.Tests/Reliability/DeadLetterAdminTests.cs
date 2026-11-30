using Aster.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Messaging.Tests.Reliability;

public sealed class DeadLetterAdminTests
{
    private static DeadLetterMessageInfo Info(string id) =>
        new(id, "orders.created", 1, "consumer-faulted", typeof(TimeoutException).FullName, DateTimeOffset.UnixEpoch, "corr-1");

    private static IDeadLetterAdmin Admin(ReliabilityFixture fx) => fx.Host.Services.GetRequiredService<IDeadLetterAdmin>();

    [Fact]
    public void DeadLetterMessageInfo_HasNoBodyOrHeaders()
    {
        var names = typeof(DeadLetterMessageInfo).GetProperties().Select(p => p.Name).ToArray();

        Assert.DoesNotContain("Body", names);
        Assert.DoesNotContain("Headers", names);
        Assert.DoesNotContain("TenantId", names);
        Assert.DoesNotContain("PartitionKey", names);
    }

    [Fact]
    public async Task Inspect_DelegatesToTransportAdmin_ReturnsSnapshot()
    {
        await using var fx = await ReliabilityFixture.StartAsync();
        fx.Scripted.InspectBehavior = (_, _, _) => Task.FromResult<IReadOnlyList<DeadLetterMessageInfo>>([Info("m-1"), Info("m-2")]);

        var result = await Admin(fx).Inspect("SCRIPTED", ReliabilityFixture.Endpoint, 25);

        Assert.Equal(new[] { "m-1", "m-2" }, result.Select(r => r.MessageId).ToArray());
        Assert.Equal(("inspect", ReliabilityFixture.Endpoint, 25), Assert.Single(fx.Scripted.AdminCalls));
    }

    [Fact]
    public async Task Requeue_DelegatesToTransportAdmin_ReturnsCount()
    {
        await using var fx = await ReliabilityFixture.StartAsync();
        fx.Scripted.RequeueBehavior = (_, max, _) => Task.FromResult(Math.Min(max, 3));

        var count = await Admin(fx).Requeue("scripted", ReliabilityFixture.Endpoint, 10_000);

        Assert.Equal(3, count);
        Assert.Equal(("requeue", ReliabilityFixture.Endpoint, 10_000), Assert.Single(fx.Scripted.AdminCalls));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(10_001)]
    public async Task Admin_MaxMessagesOutOfRange_ArgumentOutOfRange(int max)
    {
        await using var fx = await ReliabilityFixture.StartAsync();

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => Admin(fx).Inspect("scripted", ReliabilityFixture.Endpoint, max));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => Admin(fx).Requeue("scripted", ReliabilityFixture.Endpoint, max));
        Assert.Empty(fx.Scripted.AdminCalls);
    }

    [Theory]
    [InlineData("unknown-endpoint")]
    [InlineData("orders.dead-letter")]
    [InlineData("ORDERS")]
    [InlineData("")]
    public async Task Admin_UnknownEndpoint_ArgumentException(string endpoint)
    {
        await using var fx = await ReliabilityFixture.StartAsync();

        await Assert.ThrowsAsync<ArgumentException>(() => Admin(fx).Inspect("scripted", endpoint, 1));
        await Assert.ThrowsAsync<ArgumentException>(() => Admin(fx).Requeue("scripted", endpoint, 1));
        Assert.Empty(fx.Scripted.AdminCalls);
    }

    [Fact]
    public async Task Admin_UnknownTransport_ArgumentException()
    {
        await using var fx = await ReliabilityFixture.StartAsync();

        var ex = await Assert.ThrowsAsync<ArgumentException>(() => Admin(fx).Inspect("other", ReliabilityFixture.Endpoint, 1));
        Assert.Equal("transportName", ex.ParamName);
        await Assert.ThrowsAsync<ArgumentException>(() => Admin(fx).Requeue("other", ReliabilityFixture.Endpoint, 1));
    }

    [Fact]
    public async Task Admin_TransportWithoutAdmin_Unsupported()
    {
        await using var fx = await ReliabilityFixture.StartAsync(plainTransport: true);

        await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() => Admin(fx).Inspect("scripted", ReliabilityFixture.Endpoint, 1));
        await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() => Admin(fx).Requeue("scripted", ReliabilityFixture.Endpoint, 1));
    }

    [Fact]
    public async Task Admin_BeforeStart_InvalidOperation()
    {
        await using var fx = await ReliabilityFixture.StartAsync(start: false);

        await Assert.ThrowsAsync<InvalidOperationException>(() => Admin(fx).Inspect("scripted", ReliabilityFixture.Endpoint, 1));
        await Assert.ThrowsAsync<InvalidOperationException>(() => Admin(fx).Requeue("scripted", ReliabilityFixture.Endpoint, 1));
    }

    [Fact]
    public async Task Admin_AfterStop_InvalidOperation()
    {
        await using var fx = await ReliabilityFixture.StartAsync();
        await fx.Host.StopAsync();

        await Assert.ThrowsAsync<InvalidOperationException>(() => Admin(fx).Inspect("scripted", ReliabilityFixture.Endpoint, 1));
    }

    [Fact]
    public async Task Admin_SameEndpoint_OperationsSerialized()
    {
        await using var fx = await ReliabilityFixture.StartAsync();
        var firstEntered = TestAsync.NewTcs();
        var releaseFirst = TestAsync.NewTcs();
        var entries = 0;
        fx.Scripted.RequeueBehavior = async (_, _, _) =>
        {
            if (Interlocked.Increment(ref entries) == 1)
            {
                firstEntered.TrySetResult();
                await releaseFirst.Task;
            }

            return 1;
        };

        var first = Admin(fx).Requeue("scripted", ReliabilityFixture.Endpoint, 1);
        await firstEntered.Task.WaitAsync(TestAsync.SafetyTimeout);
        var second = Admin(fx).Inspect("scripted", ReliabilityFixture.Endpoint, 1);

        Assert.False(second.IsCompleted);
        Assert.Single(fx.Scripted.AdminCalls);

        releaseFirst.TrySetResult();
        Assert.Equal(1, await first.WaitAsync(TestAsync.SafetyTimeout));
        await second.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Equal(new[] { "requeue", "inspect" }, fx.Scripted.AdminCalls.Select(c => c.Operation).ToArray());
    }

    [Fact]
    public async Task Admin_WaitingForEndpointLock_HonoursCancellation()
    {
        await using var fx = await ReliabilityFixture.StartAsync();
        var firstEntered = TestAsync.NewTcs();
        var releaseFirst = TestAsync.NewTcs();
        fx.Scripted.RequeueBehavior = async (_, _, _) =>
        {
            firstEntered.TrySetResult();
            await releaseFirst.Task;
            return 0;
        };

        var first = Admin(fx).Requeue("scripted", ReliabilityFixture.Endpoint, 1);
        await firstEntered.Task.WaitAsync(TestAsync.SafetyTimeout);
        using var cts = new CancellationTokenSource();
        var second = Admin(fx).Inspect("scripted", ReliabilityFixture.Endpoint, 1, cts.Token);
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => second);
        releaseFirst.TrySetResult();
        await first.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Single(fx.Scripted.AdminCalls);
    }
}
