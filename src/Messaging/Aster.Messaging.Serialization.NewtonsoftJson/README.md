# Aster.Messaging.Serialization.NewtonsoftJson

Optional `Newtonsoft.Json` serializer adapter (`IMessageSerializer`) for ASTER Messaging.

- Preserves default `Newtonsoft.Json` behavior (`DefaultContractResolver` / PascalCase, `[JsonProperty]`, `[JsonConverter]`) for legacy wire compatibility.
- Denies all `$type` resolution by default (whether triggered by settings, `[JsonProperty]`/`[JsonObject]` attributes, or custom `IContractResolver`), requiring an explicit custom non-default `ISerializationBinder` (such as `AllowListSerializationBinder`) to resolve polymorphic types.
- Enforces a default `MaxDepth` of `64`, strict UTF-8 decoding, rejects trailing content, and throws a fixed `MessageRejectedException` without leaking payloads.
