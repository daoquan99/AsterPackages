# Legacy `Newtonsoft.Json` Serialization (`Aster.Messaging.Serialization.NewtonsoftJson`)

`Aster.Messaging.Serialization.NewtonsoftJson` is an optional extension package that plugs `Newtonsoft.Json` (`13.0.4`, `>= 13.0.3` to avoid `GHSA-5crp-9r3c-p9vr`) into ASTER Messaging through the public `IMessageSerializer` and `AsterMessagingBuilder.UseSerializer` extension points. The core `Aster.Messaging` packages remain free of any `Newtonsoft.Json` dependency.

## When to Use This Adapter

Keep the default `SystemTextJsonMessageSerializer` (`System.Text.Json`, `JsonSerializerDefaults.Web` camelCase) for new services. Adopt `Aster.Messaging.Serialization.NewtonsoftJson` when migrating or interoperating with legacy workloads that rely on:

- Existing `Newtonsoft.Json` wire payloads stored in broker queues or outbox tables.
- Message contracts annotated with `[JsonProperty]` or `[JsonConverter]`.
- Existing custom `Newtonsoft.Json.JsonConverter` implementations.
- Default `Newtonsoft.Json` casing and contract resolution (`DefaultContractResolver`, PascalCase).

## Installation and Registration

```bash
dotnet add package Aster.Messaging.Serialization.NewtonsoftJson
```

Register the serializer with `UseNewtonsoftJson`:

```csharp
using Aster.Messaging.Serialization.NewtonsoftJson;

builder.Services.AddAsterMessaging(m =>
{
    m.AddTransport<RabbitMqTransport>("rabbit", t => { /* ... */ });

    // Default Newtonsoft behavior (PascalCase, MaxDepth = 64, TypeNameHandling = None)
    m.UseNewtonsoftJson();

    // Or customize JsonSerializerSettings
    m.UseNewtonsoftJson(settings =>
    {
        settings.Converters.Add(new LegacyTagConverter());
    });

    m.AddConsumer<LegacyOrderCreatedConsumer>();
});
```

## Defaults and Differences vs. `System.Text.Json`

`NewtonsoftJsonMessageSerializer` preserves standard `Newtonsoft.Json` semantics rather than forcing camelCase:

| Aspect | `SystemTextJsonMessageSerializer` (Default) | `NewtonsoftJsonMessageSerializer` (Optional) |
|---|---|---|
| Property naming | `camelCase` (`JsonSerializerDefaults.Web`) | `PascalCase` (`DefaultContractResolver`) |
| Rename attribute | `[JsonPropertyName("...")]` | `[JsonProperty("...")]` |
| Converters | `System.Text.Json.Serialization.JsonConverter` | `Newtonsoft.Json.JsonConverter` |
| Polymorphic `$type` | Not supported | Disabled by default (`None`); requires custom non-default `ISerializationBinder` when enabled |
| Trailing data | Rejected by default | Rejected (`JsonTextReader` drained after root token) |
| Rejection exception | Fixed `MessageRejectedException` | Fixed `MessageRejectedException` (`"Message payload could not be deserialized."`) |

Serialized output is always UTF-8 without BOM and uses `settings.Formatting` (default `Formatting.None`). Construction snapshots settings once via `JsonSerializer.Create(settings)` (never reading `JsonConvert.DefaultSettings`), so subsequent mutations to `JsonSerializerSettings` have no effect.

## Security Guardrails

1. **`TypeNameHandling` requires an explicit non-default `ISerializationBinder`:**
   - Any `TypeNameHandling` value other than `TypeNameHandling.None` with a `null` binder or `DefaultSerializationBinder` is rejected at serializer construction with an `ArgumentException`.
   - Use **`AllowListSerializationBinder`** when legacy payloads require `$type` polymorphism:

   ```csharp
   m.UseNewtonsoftJson(settings =>
   {
       settings.TypeNameHandling = TypeNameHandling.Auto;
       settings.SerializationBinder = new AllowListSerializationBinder(
       [
           typeof(CardPaymentDetails),
           typeof(BankTransferDetails),
       ]);
   });
   ```

   - `AllowListSerializationBinder` resolves only explicitly allow-listed closed CLR types matched by assembly name and `Type.FullName`. Unknown types or entries missing an assembly name throw `JsonSerializationException`, which `Deserialize` translates into `MessageRejectedException`.
   - When `TypeNameHandling` is `TypeNameHandling.None`, `MetadataPropertyHandling` keeps its default and any `$type` property in incoming payloads is ignored safely.

2. **Bounded depth (`MaxDepth = 64`):**
   - If `settings` is `null` or sets `MaxDepth = null`, the serializer enforces `MaxDepth = 64` to protect against deeply nested JSON DoS payloads.

3. **Trailing content rejection & secret-safe failure handling:**
   - `Newtonsoft.Json` leaves `CheckAdditionalContent = false` by default. `NewtonsoftJsonMessageSerializer` explicitly drains `JsonTextReader` after deserializing the root value (rejecting trailing tokens or concatenated JSON objects) to match `SystemTextJsonMessageSerializer`.
   - Empty payloads, whitespace, JSON `null`, unassignable results, `JsonException` (`JsonReaderException`, `JsonSerializationException`), `NotSupportedException` / `InvalidCastException` from converters, and invalid UTF-8 sequences all throw `MessageRejectedException("Message payload could not be deserialized.")` with `InnerException = null` and no payload fragments in the message.

## Performance Note

Because `Newtonsoft.Json` uses `StreamReader`/`StreamWriter` text readers and writers with additional object allocations compared to `System.Text.Json`'s UTF-8 span pipelines, use `Aster.Messaging.Serialization.NewtonsoftJson` only where legacy wire compatibility is required. Measured throughput and allocation comparisons are published separately in the project benchmark report.
