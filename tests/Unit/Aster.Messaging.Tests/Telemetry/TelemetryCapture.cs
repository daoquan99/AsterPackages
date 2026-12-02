using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace Aster.Messaging.Tests.Telemetry;

[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class ActivityTestGroup
{
    public const string Name = "Activity";
}

internal sealed record CapturedMeasurement(string Instrument, double Value, IReadOnlyList<KeyValuePair<string, object?>> Tags);

/// <summary>
/// Captures activities and measurements emitted by one runtime instance's <see cref="ActivitySource"/> and <see cref="Meter"/> only,
/// so parallel tests using other runtimes never interfere.
/// </summary>
internal sealed class TelemetryCapture : IDisposable
{
    public static readonly string[] SpanAttributeAllowList =
    [
        "messaging.system",
        "messaging.operation.type",
        "messaging.operation.name",
        "messaging.destination.name",
        "messaging.message.id",
        "messaging.message.conversation_id",
        "messaging.consumer.group.name",
        "messaging.destination.partition.id",
        "messaging.message.body.size",
        "error.type",
        "aster.transport.name",
        "aster.endpoint.name",
        "aster.message.type",
        "aster.message.schema_version",
        "aster.delivery.attempt",
        "aster.redelivery.count",
    ];

    public static readonly string[] MetricTagAllowList =
    [
        "messaging.system",
        "aster.transport.name",
        "aster.endpoint.name",
        "messaging.destination.name",
        "aster.message.type",
        "messaging.operation.name",
        "outcome",
        "error.type",
        "kind",
        "reason",
    ];

    private readonly ActivityListener? _activityListener;
    private readonly MeterListener? _meterListener;

    public TelemetryCapture(MessagingRuntime runtime)
    {
        var source = runtime.Telemetry.Source;
        var meter = runtime.Telemetry.Meter;

        if (source is not null)
        {
            _activityListener = new ActivityListener
            {
                ShouldListenTo = s => ReferenceEquals(s, source),
                Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = a => Activities.Enqueue(a),
            };
            ActivitySource.AddActivityListener(_activityListener);
        }

        if (meter is not null)
        {
            _meterListener = new MeterListener
            {
                InstrumentPublished = (instrument, listener) =>
                {
                    if (ReferenceEquals(instrument.Meter, meter))
                    {
                        listener.EnableMeasurementEvents(instrument);
                    }
                },
            };
            _meterListener.SetMeasurementEventCallback<int>((instrument, value, tags, _) =>
                Measurements.Enqueue(new CapturedMeasurement(instrument.Name, value, tags.ToArray())));
            _meterListener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
                Measurements.Enqueue(new CapturedMeasurement(instrument.Name, value, tags.ToArray())));
            _meterListener.SetMeasurementEventCallback<double>((instrument, value, tags, _) =>
                Measurements.Enqueue(new CapturedMeasurement(instrument.Name, value, tags.ToArray())));
            _meterListener.Start();
        }
    }

    public ConcurrentQueue<Activity> Activities { get; } = new();

    public ConcurrentQueue<CapturedMeasurement> Measurements { get; } = new();

    public IReadOnlyList<Activity> ByKind(ActivityKind kind) => Activities.Where(a => a.Kind == kind).ToArray();

    public IReadOnlyList<CapturedMeasurement> Instrument(string name) => Measurements.Where(m => m.Instrument == name).ToArray();

    public static object? Tag(CapturedMeasurement measurement, string key) =>
        measurement.Tags.FirstOrDefault(t => t.Key == key).Value;

    public void Dispose()
    {
        _activityListener?.Dispose();
        _meterListener?.Dispose();
    }
}
