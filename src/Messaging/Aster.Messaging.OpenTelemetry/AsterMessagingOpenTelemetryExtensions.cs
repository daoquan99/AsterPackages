using Aster.Messaging;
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
        /// <exception cref="ArgumentNullException"><paramref name="builder"/> is <see langword="null"/>.</exception>
        public static TracerProviderBuilder AddAsterMessagingInstrumentation(this TracerProviderBuilder builder)
        {
            ArgumentNullException.ThrowIfNull(builder);
            return builder.AddSource(AsterTelemetry.MessagingSourceName, AsterTelemetry.PersistenceSourceName);
        }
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
        /// <exception cref="ArgumentNullException"><paramref name="builder"/> is <see langword="null"/>.</exception>
        public static MeterProviderBuilder AddAsterMessagingInstrumentation(this MeterProviderBuilder builder)
        {
            ArgumentNullException.ThrowIfNull(builder);
            return builder.AddMeter(AsterTelemetry.MessagingSourceName, AsterTelemetry.PersistenceSourceName);
        }
    }
}
