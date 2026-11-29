using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;

namespace Aster.Messaging.Persistence.SqlServer;

internal sealed class SqlServerUniqueViolationClassifier : IDbUniqueViolationClassifier
{
    private const int PrimaryKeyViolationErrorNumber = 2627;
    private const int UniqueIndexViolationErrorNumber = 2601;

    public bool IsUniqueViolation(DbUpdateException exception, string constraintName)
    {
        ArgumentNullException.ThrowIfNull(exception);
        ArgumentException.ThrowIfNullOrEmpty(constraintName);

        var sqlException = FindSqlException(exception);
        if (sqlException is null)
        {
            return false;
        }

        foreach (SqlError err in sqlException.Errors)
        {
            if ((err.Number == PrimaryKeyViolationErrorNumber || err.Number == UniqueIndexViolationErrorNumber)
                && err.Message.Contains(constraintName, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return (sqlException.Number == PrimaryKeyViolationErrorNumber || sqlException.Number == UniqueIndexViolationErrorNumber)
            && sqlException.Message.Contains(constraintName, StringComparison.OrdinalIgnoreCase);
    }

    private static SqlException? FindSqlException(Exception ex)
    {
        for (var current = ex; current is not null; current = current.InnerException)
        {
            if (current is SqlException sqlEx)
            {
                return sqlEx;
            }
        }

        return null;
    }
}
