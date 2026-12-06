IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'__SCHEMA_LITERAL__')
BEGIN
    EXEC(N'CREATE SCHEMA [__SCHEMA__]');
END;

IF OBJECT_ID(N'[__SCHEMA__].[InboxMessages]', N'U') IS NULL
BEGIN
    CREATE TABLE [__SCHEMA__].[InboxMessages] (
        [ConsumerName] nvarchar(200) NOT NULL,
        [TransportName] nvarchar(128) NOT NULL,
        [MessageId] nvarchar(128) NOT NULL,
        [MessageType] nvarchar(256) NOT NULL,
        [ProcessedAtUtc] datetime2 NOT NULL,
        CONSTRAINT [PK_InboxMessages] PRIMARY KEY ([ConsumerName], [TransportName], [MessageId])
    );

    CREATE INDEX [IX_InboxMessages_ProcessedAtUtc]
        ON [__SCHEMA__].[InboxMessages] ([ProcessedAtUtc]);
END;

IF OBJECT_ID(N'[__SCHEMA__].[OutboxMessages]', N'U') IS NULL
BEGIN
    CREATE TABLE [__SCHEMA__].[OutboxMessages] (
        [Id] uniqueidentifier NOT NULL,
        [MessageId] nvarchar(128) NOT NULL,
        [MessageType] nvarchar(256) NOT NULL,
        [SchemaVersion] int NOT NULL,
        [ContentType] nvarchar(128) NOT NULL,
        [Payload] nvarchar(max) NOT NULL,
        [Headers] nvarchar(max) NOT NULL,
        [CreatedAtUtc] datetime2 NOT NULL,
        [CorrelationId] nvarchar(128) NULL,
        [CausationId] nvarchar(128) NULL,
        [TraceParent] nvarchar(256) NULL,
        [TenantId] nvarchar(128) NULL,
        [PartitionKey] nvarchar(256) NULL,
        CONSTRAINT [PK_OutboxMessages] PRIMARY KEY ([Id])
    );

    CREATE INDEX [IX_OutboxMessages_CreatedAtUtc]
        ON [__SCHEMA__].[OutboxMessages] ([CreatedAtUtc]);

    CREATE UNIQUE INDEX [UX_OutboxMessages_MessageId]
        ON [__SCHEMA__].[OutboxMessages] ([MessageId]);
END;

IF OBJECT_ID(N'[__SCHEMA__].[OutboxDeliveries]', N'U') IS NULL
BEGIN
    CREATE TABLE [__SCHEMA__].[OutboxDeliveries] (
        [Id] uniqueidentifier NOT NULL,
        [OutboxMessageId] uniqueidentifier NOT NULL,
        [TransportName] nvarchar(128) NOT NULL,
        [Destination] nvarchar(512) NOT NULL,
        [RoutingKey] nvarchar(256) NULL,
        [Status] tinyint NOT NULL,
        [AttemptCount] int NOT NULL,
        [NextAttemptAtUtc] datetime2 NOT NULL CONSTRAINT [DF_OutboxDeliveries_NextAttemptAtUtc] DEFAULT (SYSUTCDATETIME()),
        [LeaseToken] uniqueidentifier NULL,
        [LeaseUntilUtc] datetime2 NULL,
        [CreatedAtUtc] datetime2 NOT NULL CONSTRAINT [DF_OutboxDeliveries_CreatedAtUtc] DEFAULT (SYSUTCDATETIME()),
        [PublishedAtUtc] datetime2 NULL,
        [DeadLetteredAtUtc] datetime2 NULL,
        [LastError] nvarchar(4000) NULL,
        [Sequence] bigint IDENTITY(1,1) NOT NULL,
        CONSTRAINT [PK_OutboxDeliveries] PRIMARY KEY ([Id]),
        CONSTRAINT [FK_OutboxDeliveries_OutboxMessages_OutboxMessageId]
            FOREIGN KEY ([OutboxMessageId]) REFERENCES [__SCHEMA__].[OutboxMessages] ([Id]) ON DELETE CASCADE
    );

    CREATE INDEX [IX_OutboxDeliveries_Claim]
        ON [__SCHEMA__].[OutboxDeliveries] ([NextAttemptAtUtc], [CreatedAtUtc], [Sequence])
        INCLUDE ([TransportName])
        WHERE [Status] < 2;

    CREATE INDEX [IX_OutboxDeliveries_Cleanup]
        ON [__SCHEMA__].[OutboxDeliveries] ([Status], [PublishedAtUtc]);

    CREATE UNIQUE INDEX [UX_OutboxDeliveries_Message_Transport_Destination]
        ON [__SCHEMA__].[OutboxDeliveries] ([OutboxMessageId], [TransportName], [Destination]);
END;

IF OBJECT_ID(N'[__SCHEMA__].[SagaStates]', N'U') IS NULL
BEGIN
    CREATE TABLE [__SCHEMA__].[SagaStates] (
        [SagaName] nvarchar(200) NOT NULL,
        [CorrelationId] nvarchar(128) NOT NULL,
        [TenantId] nvarchar(128) NULL,
        [CurrentState] nvarchar(128) NOT NULL,
        [Data] nvarchar(max) NOT NULL,
        [CreatedAtUtc] datetime2 NOT NULL CONSTRAINT [DF_SagaStates_CreatedAtUtc] DEFAULT (SYSUTCDATETIME()),
        [UpdatedAtUtc] datetime2 NOT NULL CONSTRAINT [DF_SagaStates_UpdatedAtUtc] DEFAULT (SYSUTCDATETIME()),
        [CompletedAtUtc] datetime2 NULL,
        [Version] rowversion NOT NULL,
        CONSTRAINT [PK_SagaStates] PRIMARY KEY ([SagaName], [CorrelationId])
    );

    CREATE INDEX [IX_SagaStates_Completed]
        ON [__SCHEMA__].[SagaStates] ([CompletedAtUtc])
        WHERE [CompletedAtUtc] IS NOT NULL;
END;

IF OBJECT_ID(N'[__SCHEMA__].[__AsterDapperSchemaVersions]', N'U') IS NULL
BEGIN
    CREATE TABLE [__SCHEMA__].[__AsterDapperSchemaVersions] (
        [ScriptName] nvarchar(256) NOT NULL,
        [AppliedAtUtc] datetime2 NOT NULL CONSTRAINT [DF_AsterDapperSchemaVersions_AppliedAtUtc] DEFAULT (SYSUTCDATETIME()),
        CONSTRAINT [PK___AsterDapperSchemaVersions] PRIMARY KEY ([ScriptName])
    );
END;
