using System.Text.Json;
using Aster.Messaging.Sagas;

namespace Aster.Messaging;

/// <summary>
/// Default <see cref="IErrorClassifier"/> that treats well-known deterministic validation, deserialization,
/// configuration, and saga-state exceptions as <see cref="ErrorDisposition.Permanent"/>, and all other exceptions as <see cref="ErrorDisposition.Transient"/>.
/// </summary>
public sealed class DefaultErrorClassifier : IErrorClassifier
{
    private DefaultErrorClassifier()
    {
    }

    /// <summary>
    /// Gets the singleton <see cref="DefaultErrorClassifier"/> instance.
    /// </summary>
    public static DefaultErrorClassifier Instance { get; } = new();

    /// <inheritdoc />
    public ErrorDisposition Classify(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);

        if (exception is AggregateException aggregate)
        {
            var innerExceptions = aggregate.Flatten().InnerExceptions;
            if (innerExceptions.Count == 0)
            {
                return ErrorDisposition.Transient;
            }

            for (var i = 0; i < innerExceptions.Count; i++)
            {
                if (!IsPermanentSingle(innerExceptions[i]))
                {
                    return ErrorDisposition.Transient;
                }
            }

            return ErrorDisposition.Permanent;
        }

        return IsPermanentSingle(exception)
            ? ErrorDisposition.Permanent
            : ErrorDisposition.Transient;
    }

    private static bool IsPermanentSingle(Exception exception) =>
        exception is MessageRejectedException
            or ArgumentException
            or FormatException
            or InvalidCastException
            or NotSupportedException
            or NotImplementedException
            or JsonException
            or MessagingConfigurationException
            or UnsupportedTransportCapabilityException
            or SagaEventNotAllowedException
            or SagaDataTooLargeException;
}
