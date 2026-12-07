# ASTER Modular Monolith Sample

Demonstrates two independent EF Core modules sharing a single SQL Server database with ASTER's transactional Outbox, Inbox, Mediator, and pluggable transport (RabbitMQ or InMemory):

- **Orders module** (`orders` schema, `OrdersDbContext`): handles `CreateOrderCommand` via `Aster.Mediator`, persists an `Order`, and enqueues `OrderCreated` via `IOutboxPublisher<OrdersDbContext>` in the same SQL transaction.
- **Inventory module** (`inventory` schema, `InventoryDbContext`): consumes `OrderCreated` inside the `Aster.Messaging.Persistence.EFCore` transactional Inbox middleware and invokes `DecrementStockCommand` via `Aster.Mediator`.
- **Shared messaging schema** (`messaging` schema): mapped on both module DbContexts with `excludeFromMigrations: true` and migrated explicitly once via `AsterSqlServerMessagingSchemaMigrator.MigrateAsync`.

## Prerequisites

- .NET 10 SDK
- Docker (for SQL Server 2022 and RabbitMQ 4.1)

## Run with Docker Compose (RabbitMQ mode)

1. Copy `.env.example` to `.env` in `samples/ModularMonolith.Sample` and fill in local credentials (never commit `.env`):
   ```bash
   cd samples/ModularMonolith.Sample
   cp .env.example .env
   ```
2. Start SQL Server and RabbitMQ:
   ```bash
   docker compose up -d
   ```
3. Create the `AsterSample` database (or point `ConnectionStrings:Sql` to an existing database), then run the sample with configuration from environment variables, user secrets, or CLI arguments:
   ```bash
   dotnet run --project samples/ModularMonolith.Sample -c Release -- \
     --ConnectionStrings:Sql="<your-sql-connection-string>" \
     --RabbitMQ:Uri="<your-amqp-uri>"
   ```

## Run in `--in-memory` mode (SQL Server only)

Pass `--in-memory` to exercise the full SQL Server Outbox + Dispatcher + Inbox pipeline using `InMemoryTransport` without needing RabbitMQ:

```bash
dotnet run --project samples/ModularMonolith.Sample -c Release -- \
  --in-memory \
  --ConnectionStrings:Sql="<your-sql-connection-string>"
```

Run with `--help` to display CLI usage without requiring database or broker configuration:

```bash
dotnet run --project samples/ModularMonolith.Sample -c Release -- --help
```

## Replay & Dead-Letter Tooling

List dead-lettered outbox deliveries (SQL Server only; never displays payload or tenant values):

```bash
dotnet run --project samples/ModularMonolith.Sample -c Release -- \
  --outbox-dead-letters \
  --ConnectionStrings:Sql="<your-sql-connection-string>"
```

Replay a dead-lettered outbox delivery back to `Pending`:

```bash
dotnet run --project samples/ModularMonolith.Sample -c Release -- \
  --outbox-replay <delivery-id> \
  --ConnectionStrings:Sql="<your-sql-connection-string>"
```

Requeue up to `n` dead-lettered messages from a transport DLQ back to a configured endpoint:

```bash
dotnet run --project samples/ModularMonolith.Sample -c Release -- \
  --dlq-requeue inventory.order-created 10 \
  --ConnectionStrings:Sql="<your-sql-connection-string>" \
  --RabbitMQ:Uri="<your-amqp-uri>"
```

## Operational Notes (Fail-Closed Validation)

- **Outbox dispatcher `PublisherConfirms` check:** `OutboxDispatcher` verifies that `PublisherConfirms` is enabled for **every** transport registered in the messaging topology (fail-closed), not only transports that currently have pending outbox deliveries. If any registered transport advertises `PublisherConfirms == false`, startup fails with `MessagingConfigurationException`.
- **SQL Server `DataSource` matching:** `AddAsterSqlServerOutboxStore` validates at startup (fail-closed) that every outbox `DbContext` targets the exact same SQL Server `DataSource` and `InitialCatalog` as the outbox store using trimmed case-insensitive **string comparison**. Server aliases that resolve to the same instance (for example, `localhost` vs `.` or `127.0.0.1`) are treated as distinct strings—use the exact same `DataSource` string in all connection strings.
