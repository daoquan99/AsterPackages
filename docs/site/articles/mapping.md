# Object Mapping (`Aster.Mapping`)

`Aster.Mapping` is a convention-based and explicitly configurable object mapper that validates all rules upfront during `BuildMapper()` and compiles immutable, thread-safe delegates (`IMapper`).

## Configuration and Validation

```csharp
services.AddAsterMapping(cfg =>
{
    cfg.MaxDepth = 64; // 1..1024, default 64

    cfg.CreateMap<Order, OrderDto>()
        .ForMember(d => d.CustomerName, opt => opt.MapFrom(s => s.Customer.Name))
        .Ignore(d => d.InternalNote)
        .ReverseMap();

    cfg.AddConverter<Money, decimal>(m => m.Amount);
});
```

- `BuildMapper()` can only be called once per `MappingConfiguration`. Any configuration error across all registered maps (unmapped destination members, narrowing numeric conversions, missing enum names, unbindable constructors, duplicate maps/converters) is aggregated into a single `MappingConfigurationException`.
- Calling `IMapper.Map<TDestination>(object source)` performs an exact runtime-type lookup (non-polymorphic).
- Calling `IMapper.Map<TSource, TDestination>(TSource source, TDestination destination)` populates writable properties on an existing instance; mappings that rely on constructor-only or `init`-only members (unless ignored) throw `MappingException`.

## Mapping Rules

1. **Member matching (exact first, then ASCII-only case-insensitive):**
   - Exact ordinal name matches take precedence over case-insensitive matches.
   - Case-insensitive comparison folds **ASCII letters (`A–Z` / `a–z`) only**. Characters outside ASCII must match identically, ensuring identical binding behavior across .NET runtime and `netstandard2.0` Roslyn generator hosts.
   - Ambiguous case-insensitive matches are reported as configuration errors.
   - `Aster.Mapping` does **not** flatten nested properties by convention (for example `CustomerName` does not automatically bind to `Customer.Name` unless explicitly configured with `ForMember` / `MapFrom`).
2. **Constructors and `required` members:**
   - A parameterless public constructor is preferred when available (allowing `required` and `init` properties to be bound via member initialization).
   - Otherwise, the public constructor with the greatest number of parameters whose parameters can all be satisfied (by matching source properties, explicit `ForMember`/`MapFrom` rules, or parameter default values) is selected.
   - `Ignore(...)` cannot be applied to `required` destination members or satisfied non-optional constructor parameters.
3. **Lossless numeric conversions only:**
   - Only widening conversions that cannot lose magnitude or precision are permitted implicitly (for example `int -> long`, `byte -> int`, `float -> double`, `int -> decimal`). Narrowing or signed/unsigned cross conversions require an explicit `AddConverter<,>` or `ForMember`/`MapFrom`.
4. **Safe enum conversions:**
   - `[Flags]` enums cannot be converted implicitly by name or string; use a custom converter.
   - Enum-to-enum and enum-to-string match by **exact member name** (not underlying numeric value). When an enum declares multiple aliases with the same underlying numeric value, the **first declared member in metadata order** (`FieldInfo.MetadataToken`) wins deterministically.
   - Undefined source enum values or unrecognized strings throw `MappingException` without echoing raw input values.
5. **Nullable handling and collections:**
   - Mapping `T?` to non-nullable `T` throws `MappingException` at runtime if the source value is `null`.
   - Supported destination collection shapes (`T[]`, `List<T>`, `IList<T>`, `ICollection<T>`, `IReadOnlyList<T>`, `IReadOnlyCollection<T>`, `IEnumerable<T>`) allocate a new destination collection and enumerate the source sequence once. Other collection types (such as `ImmutableArray<T>`) require an explicit converter.

## Cycle Protection and Inline Nested Mapping

- `MaxDepth` (range `1..1024`, default `64`) combined with `RuntimeHelpers.TryEnsureSufficientExecutionStack()` prevents stack overflow on cyclic object graphs by throwing `MappingException`.
- During `BuildMapper()`, `MappingCompiler` constructs the map dependency graph and computes strongly connected components (Tarjan SCC).
- **Non-recursive nested maps** (including collection element maps) are inlined directly into the parent expression tree up to `InlineNodeBudget = 2000` expression nodes and `MaxInlineDepth = 8` nesting levels, preserving exact depth checks, null semantics, and exception messages.
- Maps belonging to cyclic/recursive SCCs or exceeding the inline budget remain slot-based delegate invocations.
- Generated maps registered via `Aster.Mapping.SourceGenerator` integrate cleanly with runtime maps via `AddGeneratedMap` and verify structural fingerprint `v2` during `BuildMapper()`.
