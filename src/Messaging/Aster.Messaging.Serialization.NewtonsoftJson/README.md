# Aster.Messaging.Serialization.NewtonsoftJson

Optional `Newtonsoft.Json` (`13.0.4`) serializer adapter (`IMessageSerializer`) for ASTER Messaging that preserves legacy `DefaultContractResolver` (PascalCase), `[JsonProperty]`, and custom `JsonConverter`s without adding `Newtonsoft.Json` to core `Aster.Messaging`. Denies `$type` resolution by default unless a custom non-default `ISerializationBinder` (such as `AllowListSerializationBinder`) is configured, enforces a default `MaxDepth` of `64`, rejects trailing content and invalid UTF-8, and throws `MessageRejectedException` without leaking payloads.

## Installation

```bash
dotnet add package Aster.Messaging
dotnet add package Aster.Messaging.Serialization.NewtonsoftJson
```

## Quick Start

```csharp
using Aster.Messaging;
using Aster.Messaging.Serialization.NewtonsoftJson;
using Microsoft.Extensions.DependencyInjection;
using Newtonsoft.Json;

services.AddAsterMessaging(m =>
{
    m.UseNewtonsoftJson(settings =>
    {
        settings.TypeNameHandling = TypeNameHandling.Auto;
        settings.SerializationBinder = new AllowListSerializationBinder(
        [
            typeof(OrderCreated),
        ]);
    });
    m.AddConsumer<OrderCreatedConsumer>();
});
```

## Documentation

- [Newtonsoft.Json Serialization Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/serialization-newtonsoft.md)
- [Messaging Runtime Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/messaging.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)

## Legal

ASTER is provided under the Apache License 2.0.

See the [Disclaimer and Limitation of Liability](https://github.com/daoquan99/AsterPackages#disclaimer-and-limitation-of-liability)
and [LICENSE](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE).
