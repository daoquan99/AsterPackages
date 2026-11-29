using Microsoft.EntityFrameworkCore;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

/// <summary>
/// Provider-specific classifier that determines whether a <see cref="DbUpdateException"/> represents a unique
/// or primary key constraint violation on a specific named database constraint.
/// </summary>
public interface IDbUniqueViolationClassifier
{
    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="exception"/> represents a unique or primary key violation
    /// targeting <paramref name="constraintName"/>.
    /// </summary>
    /// <param name="exception">The database update exception thrown by EF Core.</param>
    /// <param name="constraintName">The expected database primary key or unique constraint name.</param>
    /// <returns><see langword="true"/> if the exception matches a unique violation on <paramref name="constraintName"/>; otherwise <see langword="false"/>.</returns>
    bool IsUniqueViolation(DbUpdateException exception, string constraintName);
}
