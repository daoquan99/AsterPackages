# Aster.Messaging.Serialization.NewtonsoftJson

Optional `Newtonsoft.Json` (`13.0.4`) serializer adapter (`IMessageSerializer`) for ASTER Messaging that preserves legacy `DefaultContractResolver` (PascalCase), `[JsonProperty]`, and custom `JsonConverter`s without adding `Newtonsoft.Json` to core `Aster.Messaging`. Denies `$type` resolution by default unless a custom non-default `ISerializationBinder` (such as `AllowListSerializationBinder`) is configured, enforces a default `MaxDepth` of `64`, rejects trailing content and invalid UTF-8, and throws `MessageRejectedException` without leaking payloads.

## Installation

```bash
dotnet add package Aster.Messaging --prerelease
dotnet add package Aster.Messaging.Serialization.NewtonsoftJson --prerelease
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

- See the *Newtonsoft.Json Serialization Guide* article in the ASTER documentation (`docs/site/articles/serialization-newtonsoft.md`).
- See the *Messaging Runtime Guide* article in the ASTER documentation (`docs/site/articles/messaging.md`).
