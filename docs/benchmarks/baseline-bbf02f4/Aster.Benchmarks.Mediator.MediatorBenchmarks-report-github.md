```

BenchmarkDotNet v0.15.8, Windows 11 (10.0.26300.10075)
13th Gen Intel Core i7-13700H 2.40GHz, 1 CPU, 20 logical and 14 physical cores
.NET SDK 11.0.100
  [Host]     : .NET 10.0.12 (10.0.12, 10.0.1226.42308), X64 RyuJIT x86-64-v3
  DefaultJob : .NET 10.0.12 (10.0.12, 10.0.1226.42308), X64 RyuJIT x86-64-v3


```
| Method              | Mean     | Error    | StdDev   | Gen0   | Allocated |
|-------------------- |---------:|---------:|---------:|-------:|----------:|
| Send_NoBehavior     | 41.08 ns | 0.742 ns | 0.694 ns | 0.0197 |     248 B |
| Send_TwoBehaviors   | 85.06 ns | 1.734 ns | 1.927 ns | 0.0452 |     568 B |
| Publish_TwoHandlers | 37.63 ns | 0.627 ns | 0.556 ns | 0.0038 |      48 B |
