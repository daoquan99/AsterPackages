using BenchmarkDotNet.Running;

namespace Aster.Benchmarks.Messaging;

internal static class Program
{
    private static int Main(string[] args)
    {
        if (args is ["--verify-parity"])
        {
            MessagingParity.VerifyAll();
            Console.WriteLine("All messaging benchmark parity and fairness checks passed.");
            return 0;
        }

        BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
        return 0;
    }
}
