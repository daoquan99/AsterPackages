using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

namespace Aster.Messaging.OpenTelemetry.Tests;

public sealed class OpenTelemetryScaffoldTests
{
    [Fact]
    public void ExtensionTypes_AndRuntimeHooks_AreAccessible()
    {
        Assert.NotNull(typeof(AsterMessagingTracerProviderBuilderExtensions));
        Assert.NotNull(typeof(AsterMessagingMeterProviderBuilderExtensions));
        Assert.NotNull(typeof(AsterTelemetry));
        Assert.NotNull(typeof(MessagingRuntimeTestHooks));
    }
}
