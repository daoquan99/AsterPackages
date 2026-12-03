using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace Aster.Messaging.Persistence.SqlServer.Migrations;

/// <inheritdoc />
internal partial class AddOutboxDeliverySequence : Migration
{
    private static readonly string[] ClaimIndexColumns = ["NextAttemptAtUtc", "CreatedAtUtc", "Sequence"];
    private static readonly string[] OldClaimIndexColumns = ["NextAttemptAtUtc", "CreatedAtUtc"];
    private static readonly string[] ClaimIncludeColumns = ["TransportName"];

    /// <inheritdoc />
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.DropIndex(
            name: "IX_OutboxDeliveries_Claim",
            schema: "messaging",
            table: "OutboxDeliveries");

        migrationBuilder.AddColumn<long>(
            name: "Sequence",
            schema: "messaging",
            table: "OutboxDeliveries",
            type: "bigint",
            nullable: false,
            defaultValue: 0L)
            .Annotation("SqlServer:Identity", "1, 1");

        migrationBuilder.CreateIndex(
            name: "IX_OutboxDeliveries_Claim",
            schema: "messaging",
            table: "OutboxDeliveries",
            columns: ClaimIndexColumns,
            filter: "[Status] < 2")
            .Annotation("SqlServer:Include", ClaimIncludeColumns);
    }

    /// <inheritdoc />
    protected override void Down(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.DropIndex(
            name: "IX_OutboxDeliveries_Claim",
            schema: "messaging",
            table: "OutboxDeliveries");

        migrationBuilder.DropColumn(
            name: "Sequence",
            schema: "messaging",
            table: "OutboxDeliveries");

        migrationBuilder.CreateIndex(
            name: "IX_OutboxDeliveries_Claim",
            schema: "messaging",
            table: "OutboxDeliveries",
            columns: OldClaimIndexColumns,
            filter: "[Status] < 2")
            .Annotation("SqlServer:Include", ClaimIncludeColumns);
    }
}
