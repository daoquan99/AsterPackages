# Aster.Messaging.Transport.Redis

Redis Streams transport adapter for ASTER Messaging built on `StackExchange.Redis` (`3.4.35`), targeting Redis `6.2+` with `maxmemory-policy noeviction` and appropriate server persistence (`appendonly yes`). Implements `IMessageTransport`, pipelined `ITransportBatchPublisher`, `ITransportHealthProbe`, `IDeadLetterQueueAdmin`, PEL lease heartbeats (`XCLAIM 0 JUSTID`), `XAUTOCLAIM`, and safe `XTRIM MINID ~`. Delivery semantics are at-least-once (not exactly-once).

## Installation

```bash
dotnet add package Aster.Messaging --prerelease
dotnet add package Aster.Messaging.Transport.Redis --prerelease
```

## Quick Start

```csharp
using Aster.Messaging;
using Aster.Messaging.Transport.Redis;
using Microsoft.Extensions.DependencyInjection;

services.AddAsterMessaging(messaging =>
{
    messaging.AddTransport<RedisTransport>("redis", t =>
    {
        t.EndPoints("localhost:6379");
        t.KeyPrefix = "orders";
        t.MaxDeliveryCount = 10;
        t.ConfigureSecurity(sec =>
        {
            sec.User = "aster";
            sec.PasswordProvider = () => redisPassword;
            sec.UseTls = true;
            sec.TlsHost = "redis.internal";
        });
    });

    messaging.UseDefaultTransport("redis");
    messaging.AddConsumer<OrderCreatedConsumer>();
});
```

## Documentation

- See the *Redis Streams Transport Guide* article in the ASTER documentation (`docs/site/articles/transports-redis.md`).
- See the *Delivery Semantics* article in the ASTER documentation (`docs/site/articles/delivery-semantics.md`).
