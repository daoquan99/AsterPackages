using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace Aster.Messaging.Persistence.PostgreSql;

internal sealed class PostgreSqlUniqueViolationClassifier : IDbUniqueViolationClassifier
{
    public bool IsUniqueViolation(DbUpdateException exception, string constraintName)
    {
        ArgumentNullException.ThrowIfNull(exception);
        ArgumentException.ThrowIfNullOrEmpty(constraintName);

        return exception.InnerException is PostgresException pgEx
            && string.Equals(pgEx.SqlState, PostgresErrorCodes.UniqueViolation, StringComparison.Ordinal)
            && string.Equals(pgEx.ConstraintName, constraintName, StringComparison.Ordinal);
    }
}
