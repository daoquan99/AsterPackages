using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace Aster.Messaging.Persistence.SqlServer.Migrations;

internal partial class InitialMessagingSchema : Migration
{
    private static readonly string[] ClaimIndexColumns = ["NextAttemptAtUtc", "CreatedAtUtc"];
    private static readonly string[] ClaimIncludeColumns = ["TransportName"];
    private static readonly string[] CleanupIndexColumns = ["Status", "PublishedAtUtc"];
    private static readonly string[] DeliveryUniqueColumns = ["OutboxMessageId", "TransportName", "Destination"];

    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.EnsureSchema(
            name: "messaging");

        migrationBuilder.CreateTable(
            name: "InboxMessages",
            schema: "messaging",
            columns: table => new
            {
                ConsumerName = table.Column<string>(type: "nvarchar(200)", maxLength: 200, nullable: false),
                TransportName = table.Column<string>(type: "nvarchar(128)", maxLength: 128, nullable: false),
                MessageId = table.Column<string>(type: "nvarchar(128)", maxLength: 128, nullable: false),
                MessageType = table.Column<string>(type: "nvarchar(256)", maxLength: 256, nullable: false),
                ProcessedAtUtc = table.Column<DateTime>(type: "datetime2", nullable: false),
            },
            constraints: table =>
            {
                table.PrimaryKey("PK_InboxMessages", x => new { x.ConsumerName, x.TransportName, x.MessageId });
            });

        migrationBuilder.CreateTable(
            name: "OutboxMessages",
            schema: "messaging",
            columns: table => new
            {
                Id = table.Column<Guid>(type: "uniqueidentifier", nullable: false),
                MessageId = table.Column<string>(type: "nvarchar(128)", maxLength: 128, nullable: false),
                MessageType = table.Column<string>(type: "nvarchar(256)", maxLength: 256, nullable: false),
                SchemaVersion = table.Column<int>(type: "int", nullable: false),
                ContentType = table.Column<string>(type: "nvarchar(128)", maxLength: 128, nullable: false),
                Payload = table.Column<string>(type: "nvarchar(max)", nullable: false),
                Headers = table.Column<string>(type: "nvarchar(max)", nullable: false),
                CreatedAtUtc = table.Column<DateTime>(type: "datetime2", nullable: false),
                CorrelationId = table.Column<string>(type: "nvarchar(128)", maxLength: 128, nullable: true),
                CausationId = table.Column<string>(type: "nvarchar(128)", maxLength: 128, nullable: true),
                TraceParent = table.Column<string>(type: "nvarchar(256)", maxLength: 256, nullable: true),
                TenantId = table.Column<string>(type: "nvarchar(128)", maxLength: 128, nullable: true),
                PartitionKey = table.Column<string>(type: "nvarchar(256)", maxLength: 256, nullable: true),
            },
            constraints: table =>
            {
                table.PrimaryKey("PK_OutboxMessages", x => x.Id);
            });

        migrationBuilder.CreateTable(
            name: "OutboxDeliveries",
            schema: "messaging",
            columns: table => new
            {
                Id = table.Column<Guid>(type: "uniqueidentifier", nullable: false),
                OutboxMessageId = table.Column<Guid>(type: "uniqueidentifier", nullable: false),
                TransportName = table.Column<string>(type: "nvarchar(128)", maxLength: 128, nullable: false),
                Destination = table.Column<string>(type: "nvarchar(512)", maxLength: 512, nullable: false),
                RoutingKey = table.Column<string>(type: "nvarchar(256)", maxLength: 256, nullable: true),
                Status = table.Column<byte>(type: "tinyint", nullable: false),
                AttemptCount = table.Column<int>(type: "int", nullable: false),
                NextAttemptAtUtc = table.Column<DateTime>(type: "datetime2", nullable: false, defaultValueSql: "SYSUTCDATETIME()"),
                LeaseToken = table.Column<Guid>(type: "uniqueidentifier", nullable: true),
                LeaseUntilUtc = table.Column<DateTime>(type: "datetime2", nullable: true),
                CreatedAtUtc = table.Column<DateTime>(type: "datetime2", nullable: false, defaultValueSql: "SYSUTCDATETIME()"),
                PublishedAtUtc = table.Column<DateTime>(type: "datetime2", nullable: true),
                DeadLetteredAtUtc = table.Column<DateTime>(type: "datetime2", nullable: true),
                LastError = table.Column<string>(type: "nvarchar(4000)", maxLength: 4000, nullable: true),
            },
            constraints: table =>
            {
                table.PrimaryKey("PK_OutboxDeliveries", x => x.Id);
                table.ForeignKey(
                    name: "FK_OutboxDeliveries_OutboxMessages_OutboxMessageId",
                    column: x => x.OutboxMessageId,
                    principalSchema: "messaging",
                    principalTable: "OutboxMessages",
                    principalColumn: "Id",
                    onDelete: ReferentialAction.Cascade);
            });

        migrationBuilder.CreateIndex(
            name: "IX_InboxMessages_ProcessedAtUtc",
            schema: "messaging",
            table: "InboxMessages",
            column: "ProcessedAtUtc");

        migrationBuilder.CreateIndex(
            name: "IX_OutboxDeliveries_Claim",
            schema: "messaging",
            table: "OutboxDeliveries",
            columns: ClaimIndexColumns,
            filter: "[Status] < 2")
            .Annotation("SqlServer:Include", ClaimIncludeColumns);

        migrationBuilder.CreateIndex(
            name: "IX_OutboxDeliveries_Cleanup",
            schema: "messaging",
            table: "OutboxDeliveries",
            columns: CleanupIndexColumns);

        migrationBuilder.CreateIndex(
            name: "UX_OutboxDeliveries_Message_Transport_Destination",
            schema: "messaging",
            table: "OutboxDeliveries",
            columns: DeliveryUniqueColumns,
            unique: true);

        migrationBuilder.CreateIndex(
            name: "UX_OutboxMessages_MessageId",
            schema: "messaging",
            table: "OutboxMessages",
            column: "MessageId",
            unique: true);
    }

    protected override void Down(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.DropTable(
            name: "InboxMessages",
            schema: "messaging");

        migrationBuilder.DropTable(
            name: "OutboxDeliveries",
            schema: "messaging");

        migrationBuilder.DropTable(
            name: "OutboxMessages",
            schema: "messaging");
    }
}
