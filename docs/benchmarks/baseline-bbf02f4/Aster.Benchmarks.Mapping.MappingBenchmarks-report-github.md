```

BenchmarkDotNet v0.15.8, Windows 11 (10.0.26300.10075)
13th Gen Intel Core i7-13700H 2.40GHz, 1 CPU, 20 logical and 14 physical cores
.NET SDK 11.0.100
  [Host]     : .NET 10.0.12 (10.0.12, 10.0.1226.42308), X64 RyuJIT x86-64-v3
  DefaultJob : .NET 10.0.12 (10.0.12, 10.0.1226.42308), X64 RyuJIT x86-64-v3


```
| Method                         | Mean      | Error    | StdDev   | Gen0   | Allocated |
|------------------------------- |----------:|---------:|---------:|-------:|----------:|
| &#39;Flat DTO (10 properties)&#39;     |  19.63 ns | 0.452 ns | 1.075 ns | 0.0083 |     104 B |
| &#39;Nested DTO + List (10 items)&#39; | 157.19 ns | 3.046 ns | 3.508 ns | 0.0629 |     792 B |
