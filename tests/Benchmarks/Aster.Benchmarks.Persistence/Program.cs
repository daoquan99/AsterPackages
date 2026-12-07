using BenchmarkDotNet.Running;

namespace Aster.Benchmarks.Persistence;

internal static class Program
{
    private static int Main(string[] args)
    {
        // Note: Commercial Dapper Plus (Z.Dapper.Plus) is not bundled (ADR-003 / ADR-039): Not run (license).
        if (args is ["--verify-parity"])
        {
            PersistenceStoreBenchmarks.VerifyParity();
            DapperCandidateBenchmarks.VerifyParity();
            Console.WriteLine("All persistence benchmark parity checks passed. (Dapper Plus: Not run (license))");
            return 0;
        }

        BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
        return 0;
    }
}
