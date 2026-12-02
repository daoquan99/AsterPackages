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
| Polymorphic `$type` | Not supported | Deny-all by default (`DenyAllSerializationBinder`); any `$type` (settings or attributes) resolves only through a user-supplied custom `ISerializationBinder` |
| Trailing data | Rejected by default | Rejected (`JsonTextReader` drained after root token) |
| Rejection exception | Fixed `MessageRejectedException` | Fixed `MessageRejectedException` (`"Message payload could not be deserialized."`) |

Serialized output is always UTF-8 without BOM and uses `settings.Formatting` (default `Formatting.None`). Construction snapshots settings once via `JsonSerializer.Create(settings)` (never reading `JsonConvert.DefaultSettings`). Note that this snapshot is **shallow**: primitive settings and the `Converters` list are isolated from later mutations to `settings`, whereas shared mutable reference instances such as a custom `ContractResolver` or individual `JsonConverter` instances remain shared with the caller.

## Security Guardrails

1. **Deny-all `$type` resolution by default (settings, attributes, and `IContractResolver`):**
   - Any `TypeNameHandling` value other than `TypeNameHandling.None` with a `null` binder, `DefaultSerializationBinder`, any subclass of `DefaultSerializationBinder`, or the legacy `JsonSerializerSettings.Binder` adapter (`SerializationBinderAdapter`) wrapping `DefaultSerializationBinder` is rejected at serializer construction with an `ArgumentException`. (Callers must also avoid writing custom `ISerializationBinder` wrappers that delegate to `DefaultSerializationBinder`, as arbitrary user wrappers cannot be reliably detected at runtime.)
   - Whenever no custom binder is configured (including the default `TypeNameHandling.None`), the serializer assigns an internal `DenyAllSerializationBinder`. Consequently, **all** `$type` resolution — whether triggered by `settings.TypeNameHandling`, `[JsonProperty(TypeNameHandling=...)]`, `[JsonProperty(ItemTypeNameHandling=...)]`, `[JsonObject(ItemTypeNameHandling=...)]`, `[JsonArray]`/`[JsonDictionary]`, or a custom `IContractResolver` — is denied by default and can only resolve through a user-supplied custom binder.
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

   - `AllowListSerializationBinder` normalizes assembly and type keys (stripping `Version`, `Culture`, and `PublicKeyToken` from both outer names and `[[...]]` generic type arguments) for both `BindToName` and `BindToType`, resolving only explicitly allow-listed closed CLR types. Unknown types or entries missing an assembly name throw `JsonSerializationException`, which `Deserialize` translates into `MessageRejectedException`.
   - When `TypeNameHandling` is `TypeNameHandling.None` and no contract attribute or resolver enables type-name handling, plain `$type` properties are ignored; if any attribute or resolver triggers `$type` resolution without a custom binder, `DenyAllSerializationBinder` rejects the payload with `MessageRejectedException`.

2. **Bounded depth (`MaxDepth = 64`):**
   - If `settings` is `null` or sets `MaxDepth = null`, the serializer enforces `MaxDepth = 64` to protect against deeply nested JSON DoS payloads.

3. **Strict UTF-8 decoding, trailing content rejection & secret-safe failure handling:**
   - `Deserialize` strips only an explicit UTF-8 BOM (`0xEF 0xBB 0xBF`) and disables BOM auto-detection (`detectEncodingFromByteOrderMarks: false`) with `UTF8Encoding(false, throwOnInvalidBytes: true)` so UTF-16/UTF-32 BOMs and invalid UTF-8 sequences are rejected.
   - `Newtonsoft.Json` leaves `CheckAdditionalContent = false` by default. `NewtonsoftJsonMessageSerializer` explicitly drains `JsonTextReader` after deserializing the root value (rejecting trailing tokens or concatenated JSON objects) to match `SystemTextJsonMessageSerializer`.
   - Empty or BOM-only payloads, whitespace, JSON `null`, unassignable results, `JsonException` (`JsonReaderException`, `JsonSerializationException`), `NotSupportedException` / `InvalidCastException` / `FormatException` / `OverflowException` from converters, and invalid UTF-8 or non-UTF-8 BOM sequences (`DecoderFallbackException`) all throw `MessageRejectedException("Message payload could not be deserialized.")` with `InnerException = null` and no payload fragments in the message.

## Performance Note

Because `Newtonsoft.Json` uses `StreamReader`/`StreamWriter` text readers and writers with additional object allocations compared to `System.Text.Json`'s UTF-8 span pipelines, use `Aster.Messaging.Serialization.NewtonsoftJson` only where legacy wire compatibility is required. Measured throughput and allocation comparisons are published separately in the project benchmark report.
