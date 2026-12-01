using Aster.Benchmarks.Comparison;
using BenchmarkDotNet.Running;

if (args is ["--verify-parity"])
{
    VerifyAllParity();
    return 0;
}

BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
return 0;

static void VerifyAllParity()
{
    var mediator = new MediatorComparisonBenchmarks();
    mediator.Setup();
    try
    {
        mediator.IterationSetup();
        try
        {
            if (mediator.Send_NoBehavior_AsterRuntime().GetAwaiter().GetResult() != 43
                || mediator.Send_NoBehavior_AsterGenerated().GetAwaiter().GetResult() != 43
                || mediator.Send_NoBehavior_MediatR().GetAwaiter().GetResult() != 43
                || mediator.Send_NoBehavior_Mediator().AsTask().GetAwaiter().GetResult() != 43
                || mediator.Send_TwoBehaviors_AsterRuntime().GetAwaiter().GetResult() != 43
                || mediator.Send_TwoBehaviors_AsterGenerated().GetAwaiter().GetResult() != 43
                || mediator.Send_TwoBehaviors_MediatR().GetAwaiter().GetResult() != 43
                || mediator.Send_TwoBehaviors_Mediator().AsTask().GetAwaiter().GetResult() != 43)
            {
                throw new InvalidOperationException("Mediator Send parity check failed.");
            }

            mediator.Publish_TwoHandlers_AsterRuntime().GetAwaiter().GetResult();
            mediator.Publish_TwoHandlers_AsterGenerated().GetAwaiter().GetResult();
            mediator.Publish_TwoHandlers_MediatR().GetAwaiter().GetResult();
            mediator.Publish_TwoHandlers_Mediator().AsTask().GetAwaiter().GetResult();
        }
        finally
        {
            mediator.IterationCleanup();
        }
    }
    finally
    {
        mediator.Cleanup();
    }

    var flat = new MappingFlatComparisonBenchmarks();
    flat.Setup();
    var expectedFlat = flat.HandWritten();
    ParityAssertions.AssertEqualJson(expectedFlat, flat.AsterRuntime(), "Flat", nameof(flat.AsterRuntime));
    ParityAssertions.AssertEqualJson(expectedFlat, flat.AsterGenerated(), "Flat", nameof(flat.AsterGenerated));
    ParityAssertions.AssertEqualJson(expectedFlat, flat.AsterGeneratedDirect(), "Flat", nameof(flat.AsterGeneratedDirect));
    ParityAssertions.AssertEqualJson(expectedFlat, flat.AutoMapper(), "Flat", nameof(flat.AutoMapper));
    ParityAssertions.AssertEqualJson(expectedFlat, flat.Mapperly(), "Flat", nameof(flat.Mapperly));

    var nested = new MappingNestedComparisonBenchmarks();
    nested.Setup();
    var expectedNested = nested.HandWritten();
    ParityAssertions.AssertEqualJson(expectedNested, nested.AsterRuntime(), "Nested", nameof(nested.AsterRuntime));
    ParityAssertions.AssertEqualJson(expectedNested, nested.AsterInline(), "Nested", nameof(nested.AsterInline));
    ParityAssertions.AssertEqualJson(expectedNested, nested.AsterGenerated(), "Nested", nameof(nested.AsterGenerated));
    ParityAssertions.AssertEqualJson(expectedNested, nested.AsterGeneratedDirect(), "Nested", nameof(nested.AsterGeneratedDirect));
    ParityAssertions.AssertEqualJson(expectedNested, nested.AutoMapper(), "Nested", nameof(nested.AutoMapper));
    ParityAssertions.AssertEqualJson(expectedNested, nested.Mapperly(), "Nested", nameof(nested.Mapperly));

    Console.WriteLine("All comparison benchmark parity and fairness checks passed.");
}

internal sealed partial class Program;
