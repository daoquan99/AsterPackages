using Aster.Benchmarks.Comparison.Foundatio;
using BenchmarkDotNet.Running;

namespace Aster.Benchmarks.Comparison;

internal static partial class Program
{
    private static int Main(string[] args)
    {
        if (args is ["--verify-parity"])
        {
            MediatorParity.VerifyAll();
            MappingParity.VerifyAll();
            Console.WriteLine("All comparison benchmark parity and fairness checks passed.");
            return 0;
        }

        BenchmarkSwitcher
            .FromAssemblies([typeof(Program).Assembly, typeof(FoundatioComparisonAssemblyMarker).Assembly])
            .Run(args);
        return 0;
    }
}
