# Aster.Messaging.Transport.Redis

Redis Streams transport adapter for ASTER Messaging built on `StackExchange.Redis` (`3.4.35`), targeting Redis `6.2+` with `maxmemory-policy noeviction` and appropriate server persistence (`appendonly yes`). Implements `IMessageTransport`, pipelined `ITransportBatchPublisher`, `ITransportHealthProbe`, `IDeadLetterQueueAdmin`, PEL lease heartbeats (`XCLAIM 0 JUSTID`), `XAUTOCLAIM`, and safe `XTRIM MINID ~`. Delivery semantics are at-least-once (not exactly-once).

## Installation

```bash
dotnet add package Aster.Messaging
dotnet add package Aster.Messaging.Transport.Redis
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

- [Redis Streams Transport Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/transports-redis.md)
- [Delivery Semantics](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/delivery-semantics.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)

## Legal

ASTER is provided under the Apache License 2.0.

See the [Disclaimer and Limitation of Liability](https://github.com/daoquan99/AsterPackages#disclaimer-and-limitation-of-liability)
and [LICENSE](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE).
