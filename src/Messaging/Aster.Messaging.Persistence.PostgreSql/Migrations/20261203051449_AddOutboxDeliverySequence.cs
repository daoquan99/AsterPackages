using Microsoft.EntityFrameworkCore.Migrations;
using Npgsql.EntityFrameworkCore.PostgreSQL.Metadata;

#nullable disable

namespace Aster.Messaging.Persistence.PostgreSql.Migrations;

/// <inheritdoc />
internal partial class AddOutboxDeliverySequence : Migration
{
    private static readonly string[] ClaimIndexColumns = ["NextAttemptAtUtc", "CreatedAtUtc", "Sequence"];
    private static readonly string[] OldClaimIndexColumns = ["NextAttemptAtUtc", "CreatedAtUtc"];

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
            .Annotation("Npgsql:ValueGenerationStrategy", NpgsqlValueGenerationStrategy.IdentityAlwaysColumn);

        migrationBuilder.CreateIndex(
            name: "IX_OutboxDeliveries_Claim",
            schema: "messaging",
            table: "OutboxDeliveries",
            columns: ClaimIndexColumns,
            filter: "\"Status\" < 2");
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
            filter: "\"Status\" < 2");
    }
}
