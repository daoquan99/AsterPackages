# Aster.Messaging.Transport.Redis

Redis Streams transport adapter for ASTER Messaging built on `StackExchange.Redis`.

- Delivery semantics: at-least-once (not exactly-once).
- Requires Redis 6.2 or newer (`XAUTOCLAIM` and `XTRIM MINID`) with `maxmemory-policy noeviction` and appropriate persistence (`appendonly yes`).
