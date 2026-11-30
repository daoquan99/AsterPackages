using Aster.Messaging.HealthChecks;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Messaging.HealthChecks.Tests;

public sealed class HealthChecksScaffoldTests
{
    [Fact]
    public void HealthCheckContracts_AreAccessible()
    {
        Assert.NotNull(typeof(AsterMessagingHealthChecksBuilderExtensions));
        var options = new AsterOutboxHealthCheckOptions();
        Assert.Equal(10_000, options.DegradedPendingThreshold);
        Assert.Equal(TimeSpan.FromMinutes(5), options.DegradedOldestPendingAge);
        Assert.Equal(long.MaxValue, options.UnhealthyDeadLetteredThreshold);
        Assert.Equal(TimeSpan.FromSeconds(5), options.QueryTimeout);
    }
}
