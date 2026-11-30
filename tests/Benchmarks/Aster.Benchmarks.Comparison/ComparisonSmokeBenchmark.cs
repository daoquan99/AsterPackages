using BenchmarkDotNet.Attributes;

namespace Aster.Benchmarks.Comparison;

[MemoryDiagnoser]
public class ComparisonSmokeBenchmark
{
    [Benchmark]
    public int Smoke() => 42;
}
