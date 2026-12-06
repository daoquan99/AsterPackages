CREATE SCHEMA IF NOT EXISTS "__SCHEMA__";

CREATE TABLE IF NOT EXISTS "__SCHEMA__"."InboxMessages" (
    "ConsumerName" varchar(200) NOT NULL,
    "TransportName" varchar(128) NOT NULL,
    "MessageId" varchar(128) NOT NULL,
    "MessageType" varchar(256) NOT NULL,
    "ProcessedAtUtc" timestamptz NOT NULL,
    CONSTRAINT "PK_InboxMessages" PRIMARY KEY ("ConsumerName", "TransportName", "MessageId")
);

CREATE INDEX IF NOT EXISTS "IX_InboxMessages_ProcessedAtUtc"
    ON "__SCHEMA__"."InboxMessages" ("ProcessedAtUtc");

CREATE TABLE IF NOT EXISTS "__SCHEMA__"."OutboxMessages" (
    "Id" uuid NOT NULL,
    "MessageId" varchar(128) NOT NULL,
    "MessageType" varchar(256) NOT NULL,
    "SchemaVersion" integer NOT NULL,
    "ContentType" varchar(128) NOT NULL,
    "Payload" text NOT NULL,
    "Headers" text NOT NULL,
    "CreatedAtUtc" timestamptz NOT NULL,
    "CorrelationId" varchar(128) NULL,
    "CausationId" varchar(128) NULL,
    "TraceParent" varchar(256) NULL,
    "TenantId" varchar(128) NULL,
    "PartitionKey" varchar(256) NULL,
    CONSTRAINT "PK_OutboxMessages" PRIMARY KEY ("Id")
);

CREATE INDEX IF NOT EXISTS "IX_OutboxMessages_CreatedAtUtc"
    ON "__SCHEMA__"."OutboxMessages" ("CreatedAtUtc");

CREATE UNIQUE INDEX IF NOT EXISTS "UX_OutboxMessages_MessageId"
    ON "__SCHEMA__"."OutboxMessages" ("MessageId");

CREATE TABLE IF NOT EXISTS "__SCHEMA__"."OutboxDeliveries" (
    "Id" uuid NOT NULL,
    "OutboxMessageId" uuid NOT NULL,
    "TransportName" varchar(128) NOT NULL,
    "Destination" varchar(512) NOT NULL,
    "RoutingKey" varchar(256) NULL,
    "Status" smallint NOT NULL,
    "AttemptCount" integer NOT NULL,
    "NextAttemptAtUtc" timestamptz NOT NULL DEFAULT now(),
    "LeaseToken" uuid NULL,
    "LeaseUntilUtc" timestamptz NULL,
    "CreatedAtUtc" timestamptz NOT NULL DEFAULT now(),
    "PublishedAtUtc" timestamptz NULL,
    "DeadLetteredAtUtc" timestamptz NULL,
    "LastError" varchar(4000) NULL,
    "Sequence" bigint GENERATED ALWAYS AS IDENTITY NOT NULL,
    CONSTRAINT "PK_OutboxDeliveries" PRIMARY KEY ("Id"),
    CONSTRAINT "FK_OutboxDeliveries_OutboxMessages_OutboxMessageId"
        FOREIGN KEY ("OutboxMessageId") REFERENCES "__SCHEMA__"."OutboxMessages" ("Id") ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS "IX_OutboxDeliveries_Claim"
    ON "__SCHEMA__"."OutboxDeliveries" ("NextAttemptAtUtc", "CreatedAtUtc", "Sequence")
    WHERE "Status" < 2;

CREATE INDEX IF NOT EXISTS "IX_OutboxDeliveries_Cleanup"
    ON "__SCHEMA__"."OutboxDeliveries" ("Status", "PublishedAtUtc");

CREATE UNIQUE INDEX IF NOT EXISTS "UX_OutboxDeliveries_Message_Transport_Destination"
    ON "__SCHEMA__"."OutboxDeliveries" ("OutboxMessageId", "TransportName", "Destination");

CREATE TABLE IF NOT EXISTS "__SCHEMA__"."SagaStates" (
    "SagaName" varchar(200) NOT NULL,
    "CorrelationId" varchar(128) NOT NULL,
    "TenantId" varchar(128) NULL,
    "CurrentState" varchar(128) NOT NULL,
    "Data" text NOT NULL,
    "CreatedAtUtc" timestamptz NOT NULL DEFAULT now(),
    "UpdatedAtUtc" timestamptz NOT NULL DEFAULT now(),
    "CompletedAtUtc" timestamptz NULL,
    "Version" bytea NOT NULL,
    CONSTRAINT "PK_SagaStates" PRIMARY KEY ("SagaName", "CorrelationId")
);

CREATE INDEX IF NOT EXISTS "IX_SagaStates_Completed"
    ON "__SCHEMA__"."SagaStates" ("CompletedAtUtc")
    WHERE "CompletedAtUtc" IS NOT NULL;

CREATE TABLE IF NOT EXISTS "__SCHEMA__"."__AsterDapperSchemaVersions" (
    "ScriptName" varchar(256) NOT NULL,
    "AppliedAtUtc" timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT "PK___AsterDapperSchemaVersions" PRIMARY KEY ("ScriptName")
);
