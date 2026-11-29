using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

namespace OpenTelemetry.Trace
{
    /// <summary>
    /// OpenTelemetry tracing registration extensions for ASTER Messaging and ASTER Messaging Persistence.
    /// </summary>
    public static class AsterMessagingTracerProviderBuilderExtensions
    {
        /// <summary>
        /// Subscribes the <see cref="TracerProviderBuilder"/> to the ASTER Messaging and Persistence activity sources.
        /// </summary>
        /// <param name="builder">The OpenTelemetry tracer provider builder.</param>
        /// <returns>The <paramref name="builder"/> for chaining.</returns>
        public static TracerProviderBuilder AddAsterMessagingInstrumentation(this TracerProviderBuilder builder) =>
            throw new NotImplementedException("Planned: w2-persistence");
    }
}

namespace OpenTelemetry.Metrics
{
    /// <summary>
    /// OpenTelemetry metrics registration extensions for ASTER Messaging and ASTER Messaging Persistence.
    /// </summary>
    public static class AsterMessagingMeterProviderBuilderExtensions
    {
        /// <summary>
        /// Subscribes the <see cref="MeterProviderBuilder"/> to the ASTER Messaging and Persistence meters.
        /// </summary>
        /// <param name="builder">The OpenTelemetry meter provider builder.</param>
        /// <returns>The <paramref name="builder"/> for chaining.</returns>
        public static MeterProviderBuilder AddAsterMessagingInstrumentation(this MeterProviderBuilder builder) =>
            throw new NotImplementedException("Planned: w2-persistence");
    }
}
