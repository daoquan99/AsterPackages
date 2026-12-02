# Aster.Messaging.Serialization.NewtonsoftJson

Optional `Newtonsoft.Json` serializer adapter (`IMessageSerializer`) for ASTER Messaging.

- Preserves default `Newtonsoft.Json` behavior (`DefaultContractResolver` / PascalCase, `[JsonProperty]`, `[JsonConverter]`) for legacy wire compatibility.
- Requires an explicit non-default `ISerializationBinder` (such as `AllowListSerializationBinder`) whenever `TypeNameHandling != TypeNameHandling.None`.
- Enforces a default `MaxDepth` of `64`, rejects trailing content, and throws a fixed `MessageRejectedException` without leaking payloads.
