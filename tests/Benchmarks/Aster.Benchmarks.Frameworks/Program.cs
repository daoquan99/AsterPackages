using BenchmarkDotNet.Running;

namespace Aster.Benchmarks.Frameworks;

internal static class Program
{
    private static int Main(string[] args)
    {
        if (args is ["--verify-parity"])
        {
            FrameworkParity.VerifyAll();
            Console.WriteLine("All framework reference benchmark parity and fairness checks passed.");
            return 0;
        }

        BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
        return 0;
    }
}
