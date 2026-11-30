using System.Runtime.InteropServices;
using Microsoft.Extensions.DependencyInjection;
using Xunit.Abstractions;

namespace Aster.Mediator.Tests.HotPath;

/// <summary>
/// AC-P1 regression budget (tech-design-p6-p9 §R1.12): with singleton handler/behaviors that complete synchronously,
/// the per-send allocation delta between a two-behavior pipeline and a behavior-free pipeline must stay within
/// one invocation object (56 B) plus two delegates (2 × 64 B) = 184 B/op, with a 10% tolerance (202 B/op).
/// </summary>
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class AllocationBudgetSequentialGroup
{
    public const string Name = "Mediator allocation budget (sequential)";
}

[Collection(AllocationBudgetSequentialGroup.Name)]
public sealed class MediatorAllocationBudgetTests(ITestOutputHelper output)
{
    private const int WarmupIterations = 1_000;
    private const int MeasuredIterations = 10_000;
    private const double BudgetBytesPerOp = 184;
    private const double ToleratedBytesPerOp = BudgetBytesPerOp * 1.10;

    public sealed record BudgetReq(int Value) : IRequest<int>;

    public sealed class BudgetReqHandler : IRequestHandler<BudgetReq, int>
    {
        public Task<int> Handle(BudgetReq request, CancellationToken ct) => Task.FromResult(request.Value + 1);
    }

    /// <summary>Positive control: proves the behaviors really ran, so the budget cannot pass by skipping them.</summary>
    public static class BudgetInvocations
    {
        private static int _one;
        private static int _two;

        public static int One => Volatile.Read(ref _one);

        public static int Two => Volatile.Read(ref _two);

        public static void Reset()
        {
            Volatile.Write(ref _one, 0);
            Volatile.Write(ref _two, 0);
        }

        public static void HitOne() => Interlocked.Increment(ref _one);

        public static void HitTwo() => Interlocked.Increment(ref _two);
    }

    public sealed class BudgetBehaviorOne<TRequest, TResponse> : IPipelineBehavior<TRequest, TResponse>
        where TRequest : IRequest<TResponse>
    {
        public Task<TResponse> Handle(TRequest request, RequestHandlerDelegate<TResponse> next, CancellationToken ct)
        {
            BudgetInvocations.HitOne();
            return next();
        }
    }

    public sealed class BudgetBehaviorTwo<TRequest, TResponse> : IPipelineBehavior<TRequest, TResponse>
        where TRequest : IRequest<TResponse>
    {
        public Task<TResponse> Handle(TRequest request, RequestHandlerDelegate<TResponse> next, CancellationToken ct)
        {
            BudgetInvocations.HitTwo();
            return next();
        }
    }

    [Net10X64Fact]
    public void TwoBehaviors_DeltaWithinBudget()
    {
        var noBehavior = MeasureBytesPerOp(withBehaviors: false);
        var twoBehaviors = MeasureBytesPerOp(withBehaviors: true);
        var delta = twoBehaviors - noBehavior;
        output.WriteLine($"N=0: {noBehavior:F1} B/op; N=2: {twoBehaviors:F1} B/op; delta: {delta:F1} B/op (budget {BudgetBytesPerOp}, tolerated {ToleratedBytesPerOp:F1}).");

        Assert.True(
            delta <= ToleratedBytesPerOp,
            $"Two-behavior pipeline allocates {delta:F1} B/op more than the behavior-free pipeline " +
            $"(N=0: {noBehavior:F1} B/op, N=2: {twoBehaviors:F1} B/op); budget {BudgetBytesPerOp} B/op (+10% = {ToleratedBytesPerOp:F1}).");
    }

    private static double MeasureBytesPerOp(bool withBehaviors)
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o =>
        {
            o.HandlerLifetime = ServiceLifetime.Singleton;
            o.RegisterServicesFromAssemblyContaining<BudgetReqHandler>();
            if (withBehaviors)
            {
                o.AddOpenBehavior(typeof(BudgetBehaviorOne<,>));
                o.AddOpenBehavior(typeof(BudgetBehaviorTwo<,>));
            }
        });

        using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        var request = new BudgetReq(1_000);
        BudgetInvocations.Reset();

        for (var i = 0; i < WarmupIterations; i++)
        {
            RunOnce(sender, request);
        }

        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < MeasuredIterations; i++)
        {
            RunOnce(sender, request);
        }

        var after = GC.GetAllocatedBytesForCurrentThread();

        var expectedInvocations = withBehaviors ? WarmupIterations + MeasuredIterations : 0;
        Assert.Equal(expectedInvocations, BudgetInvocations.One);
        Assert.Equal(expectedInvocations, BudgetInvocations.Two);
        return (after - before) / (double)MeasuredIterations;
    }

    private static void RunOnce(ISender sender, BudgetReq request)
    {
        var task = sender.Send(request);
        if (!task.IsCompletedSuccessfully || task.Result != 1_001)
        {
            throw new InvalidOperationException("Budget pipeline must complete synchronously with the expected value.");
        }
    }
}

/// <summary>
/// A fact that only runs on .NET 10 x64, the platform the AC-P1 byte budget is defined for.
/// </summary>
public sealed class Net10X64FactAttribute : FactAttribute
{
    public Net10X64FactAttribute()
    {
        if (Environment.Version.Major != 10 || RuntimeInformation.ProcessArchitecture != Architecture.X64)
        {
            Skip = "AC-P1 allocation budget is defined for net10.0 x64 only (tech-design-p6-p9 §R1.12).";
        }
    }
}
