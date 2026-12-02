using System.Diagnostics;
using Aster.Messaging.Transport;

namespace Aster.Messaging;

internal sealed partial class MessagingRuntime
{
    public bool SupportsNativeBatch(string transportName)
    {
        var canonical = ResolveTransportName(transportName);
        lock (_gate)
        {
            return _transports.TryGetValue(canonical, out var transport)
                && transport.Publisher is ITransportBatchPublisher;
        }
    }

    public Task<IReadOnlyList<TransportBatchResult>> PublishBatch(
        string transportName,
        IReadOnlyList<TransportBatchItem> items,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(items);
        if (items.Count is 0 or > TransportBatch.MaxItems)
        {
            throw new ArgumentOutOfRangeException(
                nameof(items),
                items.Count,
                $"PublishBatch accepts between 1 and {TransportBatch.MaxItems} items.");
        }

        cancellationToken.ThrowIfCancellationRequested();

        var canonical = ResolveTransportName(transportName);
        var transport = GetTransportForPublish(canonical, allowWhileStopping: false);
        var maxHeaders = transport.Capabilities.MaxHeaderCount;

        TransportBatchResult?[]? results = null;
        List<TransportBatchItem>? validItems = null;
        List<int>? validIndices = null;

        for (var i = 0; i < items.Count; i++)
        {
            var item = items[i];
            Exception? validationError = null;
            if (item.Envelope is null)
            {
                validationError = new ArgumentNullException(nameof(items), $"Batch item at index {i} has a null envelope.");
            }
            else
            {
                try
                {
                    EnvelopeValidation.ValidateOutgoing(item.Envelope, _config.MaxMessageBodyBytes, maxHeaders);
                    if (item.Destination is not null)
                    {
                        _ = new EndpointAddress(item.Destination);
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    validationError = ex;
                }
            }

            if (validationError is not null)
            {
                if (results is null)
                {
                    results = new TransportBatchResult?[items.Count];
                    validItems = new List<TransportBatchItem>(items.Count - 1);
                    validIndices = new List<int>(items.Count - 1);
                    for (var j = 0; j < i; j++)
                    {
                        validItems.Add(items[j]);
                        validIndices.Add(j);
                    }
                }

                results[i] = new TransportBatchResult(validationError);
                continue;
            }

            if (validItems is not null)
            {
                validItems.Add(item);
                validIndices!.Add(i);
            }
        }

        if (results is null)
        {
            return ExecuteEnvelopeBatchAsync(
                canonical,
                transport,
                items,
                rethrowTransportUnavailable: true,
                requireRoutedForPublish: false,
                cancellationToken);
        }

        if (validItems!.Count == 0)
        {
            return Task.FromResult<IReadOnlyList<TransportBatchResult>>(Array.ConvertAll(results, static r => r!));
        }

        return ExecuteFilteredEnvelopeBatchAsync(canonical, transport, validItems, validIndices!, results, cancellationToken);
    }

    private async Task<IReadOnlyList<TransportBatchResult>> ExecuteFilteredEnvelopeBatchAsync(
        string canonical,
        IMessageTransport transport,
        List<TransportBatchItem> validItems,
        List<int> validIndices,
        TransportBatchResult?[] results,
        CancellationToken cancellationToken)
    {
        var validResults = await ExecuteEnvelopeBatchAsync(
            canonical,
            transport,
            validItems,
            rethrowTransportUnavailable: true,
            requireRoutedForPublish: false,
            cancellationToken).ConfigureAwait(false);

        for (var k = 0; k < validIndices.Count; k++)
        {
            results[validIndices[k]] = validResults[k];
        }

        return Array.ConvertAll(results, static r => r!);
    }

    internal async Task PublishBatchAsync<TMessage>(
        IReadOnlyList<TMessage> messages,
        Func<TMessage, PublishOptions?>? options,
        Func<TMessage, string> transportSelector,
        bool allowWhileStopping,
        CancellationToken cancellationToken)
        where TMessage : notnull
    {
        ArgumentNullException.ThrowIfNull(messages);
        ArgumentNullException.ThrowIfNull(transportSelector);

        if (messages.Count is 0 or > TransportBatch.MaxItems)
        {
            throw new ArgumentOutOfRangeException(
                nameof(messages),
                messages.Count,
                $"PublishBatch accepts between 1 and {TransportBatch.MaxItems} messages.");
        }

        string? canonicalTransport = null;
        IMessageTransport? transport = null;
        var built = new (MessageEnvelope Envelope, MessageContractId ContractId)[messages.Count];
        var seenMessageIds = new HashSet<string>(messages.Count, StringComparer.Ordinal);

        for (var i = 0; i < messages.Count; i++)
        {
            var msg = messages[i];
            if (msg is null)
            {
                throw new ArgumentNullException(nameof(messages), $"Message at index {i} is null.");
            }

            var itemTransport = ResolveTransportName(transportSelector(msg));
            if (canonicalTransport is null)
            {
                canonicalTransport = itemTransport;
                transport = GetTransportForPublish(canonicalTransport, allowWhileStopping);
            }
            else if (!string.Equals(canonicalTransport, itemTransport, StringComparison.OrdinalIgnoreCase))
            {
                throw new ArgumentException("All messages in a batch must target the same transport.");
            }

            var itemOptions = options?.Invoke(msg);
            var envelope = BuildOutgoingEnvelope(msg, itemOptions, transport!.Capabilities.MaxHeaderCount);
            if (!seenMessageIds.Add(envelope.MessageId))
            {
                throw new ArgumentException($"Duplicate MessageId '{envelope.MessageId}' in batch.", nameof(messages));
            }

            var contractId = GetContractId(msg.GetType())
                ?? new MessageContractId(envelope.MessageType, envelope.SchemaVersion);
            built[i] = (envelope, contractId);
        }

        var transportItems = new TransportBatchItem[messages.Count];
        var telemetry = _telemetry;
        Activity?[]? activities = telemetry.Enabled ? new Activity?[messages.Count] : null;
        var system = transport!.Capabilities.MessagingSystem;
        var startTimestamps = telemetry.Enabled ? new long[messages.Count] : null;

        var outerActivity = Activity.Current;
        try
        {
            for (var i = 0; i < built.Length; i++)
            {
                var (envelope, contractId) = built[i];
                if (telemetry.Enabled)
                {
                    Activity.Current = outerActivity;
                    var contractTag = telemetry.ContractTag(contractId);
                    var act = telemetry.StartProducer("publish", contractId.ToString(), canonicalTransport!, contractTag, contractTag, system);
                    if (act is not null)
                    {
                        activities![i] = act;
                        if (act.IdFormat == ActivityIdFormat.W3C)
                        {
                            Dictionary<string, string>? updatedHeaders = null;
                            if (!string.IsNullOrEmpty(act.TraceStateString) && act.TraceStateString.Length <= MessagingTelemetry.MaxTraceStateLength)
                            {
                                updatedHeaders = new Dictionary<string, string>(envelope.Headers, StringComparer.Ordinal)
                                {
                                    ["tracestate"] = act.TraceStateString,
                                };
                            }

                            envelope = envelope with
                            {
                                TraceParent = act.Id,
                                Headers = updatedHeaders ?? envelope.Headers,
                            };
                        }

                        MessagingTelemetry.EnrichProducer(act, envelope);
                    }

                    startTimestamps![i] = Stopwatch.GetTimestamp();
                }

                transportItems[i] = new TransportBatchItem(envelope, Destination: null);
            }
        }
        finally
        {
            Activity.Current = outerActivity;
        }

        var results = await ExecuteBatchCoreAsync(
            canonicalTransport!,
            transport,
            transportItems,
            activities,
            startTimestamps,
            rethrowTransportUnavailable: false,
            requireRoutedForPublish: true,
            cancellationToken).ConfigureAwait(false);

        List<BatchPublishFailure>? failures = null;
        for (var i = 0; i < results.Count; i++)
        {
            var r = results[i];
            if (r.Error is { } err)
            {
                failures ??= [];
                failures.Add(new BatchPublishFailure(
                    i,
                    transportItems[i].Envelope.MessageId,
                    ClassifyBatchFailureReason(err),
                    err.GetType().FullName));
                continue;
            }

            if (r.Result is { Routed: false })
            {
                failures ??= [];
                failures.Add(new BatchPublishFailure(
                    i,
                    transportItems[i].Envelope.MessageId,
                    "unroutable",
                    ExceptionType: null));
            }
            else if (r.Result is { Confirmed: false })
            {
                failures ??= [];
                failures.Add(new BatchPublishFailure(
                    i,
                    transportItems[i].Envelope.MessageId,
                    "not-confirmed",
                    ExceptionType: null));
            }
        }

        if (failures is { Count: > 0 })
        {
            MessagingRuntimeLog.BatchPublishPartiallyFailed(_logger, canonicalTransport!, failures.Count, messages.Count);
            throw new BatchPublishException(
                "One or more messages in the batch failed to publish.",
                failures,
                messages.Count - failures.Count);
        }
    }

    private async Task<IReadOnlyList<TransportBatchResult>> ExecuteEnvelopeBatchAsync(
        string canonicalTransport,
        IMessageTransport transport,
        IReadOnlyList<TransportBatchItem> items,
        bool rethrowTransportUnavailable,
        bool requireRoutedForPublish,
        CancellationToken cancellationToken)
    {
        var telemetry = _telemetry;
        Activity?[]? activities = telemetry.Enabled ? new Activity?[items.Count] : null;
        long[]? startTimestamps = telemetry.Enabled ? new long[items.Count] : null;
        IReadOnlyList<TransportBatchItem> effectiveItems = items;

        if (telemetry.Enabled)
        {
            var patched = new TransportBatchItem[items.Count];
            var system = transport.Capabilities.MessagingSystem;
            var outerActivity = Activity.Current;
            try
            {
                for (var i = 0; i < items.Count; i++)
                {
                    Activity.Current = outerActivity;
                    var item = items[i];
                    var envelope = item.Envelope;
                    var contractTag = telemetry.ContractTag(envelope.MessageType, envelope.SchemaVersion);
                    var isSend = item.Destination is not null;
                    var destinationTag = isSend ? telemetry.DestinationTag(item.Destination!) : contractTag;
                    var operation = isSend ? "send" : "publish";
                    var spanTarget = isSend ? item.Destination! : $"{envelope.MessageType}/v{envelope.SchemaVersion}";

                    var act = telemetry.StartProducer(operation, spanTarget, canonicalTransport, destinationTag, contractTag, system);
                    activities![i] = act;
                    if (act is { IdFormat: ActivityIdFormat.W3C } && string.IsNullOrEmpty(envelope.TraceParent))
                    {
                        envelope = envelope with { TraceParent = act.Id };
                    }

                    MessagingTelemetry.EnrichProducer(act, envelope);
                    patched[i] = new TransportBatchItem(envelope, item.Destination);
                    startTimestamps![i] = Stopwatch.GetTimestamp();
                }
            }
            finally
            {
                Activity.Current = outerActivity;
            }

            effectiveItems = patched;
        }

        return await ExecuteBatchCoreAsync(
            canonicalTransport,
            transport,
            effectiveItems,
            activities,
            startTimestamps,
            rethrowTransportUnavailable,
            requireRoutedForPublish,
            cancellationToken).ConfigureAwait(false);
    }

    private async Task<IReadOnlyList<TransportBatchResult>> ExecuteBatchCoreAsync(
        string transportName,
        IMessageTransport transport,
        IReadOnlyList<TransportBatchItem> items,
        Activity?[]? activities,
        long[]? startTimestamps,
        bool rethrowTransportUnavailable,
        bool requireRoutedForPublish,
        CancellationToken cancellationToken)
    {
        var telemetry = _telemetry;
        var system = transport.Capabilities.MessagingSystem;
        var count = items.Count;
        var results = new TransportBatchResult[count];

        try
        {
            if (transport.Publisher is ITransportBatchPublisher nativeBatch)
            {
                IReadOnlyList<TransportBatchResult> nativeResults;
                try
                {
                    nativeResults = await nativeBatch.PublishBatch(items, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException ex) when (cancellationToken.IsCancellationRequested)
                {
                    FinishRemainingTelemetryWithException(telemetry, items, activities, startTimestamps, transportName, system, fromIndex: 0, ex);
                    throw;
                }
                catch (TransportUnavailableException ex) when (rethrowTransportUnavailable)
                {
                    FinishRemainingTelemetryWithException(telemetry, items, activities, startTimestamps, transportName, system, fromIndex: 0, ex);
                    throw;
                }
                catch (InvalidOperationException ex) when (rethrowTransportUnavailable)
                {
                    var wrapped = new TransportUnavailableException($"Transport '{transportName}' is not currently ready to accept publish operations.", ex);
                    FinishRemainingTelemetryWithException(telemetry, items, activities, startTimestamps, transportName, system, fromIndex: 0, wrapped);
                    throw wrapped;
                }
                catch (Exception ex)
                {
                    var wrapped = ex is InvalidOperationException
                        ? new TransportUnavailableException($"Transport '{transportName}' is not currently ready to accept publish operations.", ex)
                        : ex;
                    for (var i = 0; i < count; i++)
                    {
                        results[i] = new TransportBatchResult(wrapped);
                    }

                    FinalizeBatchItemTelemetry(telemetry, items, results, activities, startTimestamps, transportName, system, requireRoutedForPublish);
                    return results;
                }
                finally
                {
                    telemetry.RecordBatchSize(count, transportName, system);
                }

                if (nativeResults is null || nativeResults.Count != count)
                {
                    var mismatch = new TransportUnavailableException(
                        $"Transport '{transportName}' returned {nativeResults?.Count ?? 0} batch result(s) when {count} were expected.");
                    for (var i = 0; i < count; i++)
                    {
                        results[i] = new TransportBatchResult(mismatch);
                    }

                    FinalizeBatchItemTelemetry(telemetry, items, results, activities, startTimestamps, transportName, system, requireRoutedForPublish);
                    return results;
                }

                TransportUnavailableException? nullElementError = null;
                for (var i = 0; i < count; i++)
                {
                    var itemResult = nativeResults[i];
                    if (itemResult is null)
                    {
                        nullElementError ??= new TransportUnavailableException(
                            $"Transport '{transportName}' returned a null batch result.");
                        results[i] = new TransportBatchResult(nullElementError);
                    }
                    else
                    {
                        results[i] = itemResult;
                    }
                }

                FinalizeBatchItemTelemetry(telemetry, items, results, activities, startTimestamps, transportName, system, requireRoutedForPublish);
                return results;
            }

            // Non-native transport: fall back sequentially per item while recording batch histogram (tech-design-p10 §1.3, §4.4).
            telemetry.RecordBatchSize(count, transportName, system);
            for (var i = 0; i < count; i++)
            {
                try
                {
                    cancellationToken.ThrowIfCancellationRequested();
                }
                catch (OperationCanceledException ex)
                {
                    FinishRemainingTelemetryWithException(telemetry, items, activities, startTimestamps, transportName, system, i, ex);
                    throw;
                }

                var item = items[i];
                try
                {
                    var singleResult = item.Destination is not null
                        ? await transport.Publisher.Send(item.Envelope, item.Destination, cancellationToken).ConfigureAwait(false)
                        : await transport.Publisher.Publish(item.Envelope, cancellationToken).ConfigureAwait(false);
                    results[i] = new TransportBatchResult(singleResult);
                }
                catch (OperationCanceledException ex) when (cancellationToken.IsCancellationRequested)
                {
                    FinishRemainingTelemetryWithException(telemetry, items, activities, startTimestamps, transportName, system, i, ex);
                    throw;
                }
                catch (InvalidOperationException ex)
                {
                    results[i] = new TransportBatchResult(
                        new TransportUnavailableException($"Transport '{transportName}' is not currently ready to accept publish operations.", ex));
                }
                catch (Exception ex)
                {
                    results[i] = new TransportBatchResult(ex);
                }
            }

            FinalizeBatchItemTelemetry(telemetry, items, results, activities, startTimestamps, transportName, system, requireRoutedForPublish);
            return results;
        }
        finally
        {
            if (activities is not null)
            {
                for (var i = 0; i < activities.Length; i++)
                {
                    activities[i]?.Dispose();
                }
            }
        }
    }

    private static void FinalizeBatchItemTelemetry(
        MessagingTelemetry telemetry,
        IReadOnlyList<TransportBatchItem> items,
        TransportBatchResult[] results,
        Activity?[]? activities,
        long[]? startTimestamps,
        string transportName,
        string? system,
        bool requireRoutedForPublish)
    {
        if (!telemetry.Enabled)
        {
            return;
        }

        for (var i = 0; i < items.Count; i++)
        {
            var item = items[i];
            var isSend = item.Destination is not null;
            var operation = isSend ? "send" : "publish";
            var contractTag = telemetry.ContractTag(item.Envelope.MessageType, item.Envelope.SchemaVersion);
            var destinationTag = isSend ? telemetry.DestinationTag(item.Destination!) : contractTag;
            var start = startTimestamps![i];
            var activity = activities?[i];
            var res = results[i];

            if (res.Error is { } err)
            {
                MessagingTelemetry.SetError(activity, err, MessagingTelemetry.PublishErrorStatusDescription);
                telemetry.RecordSent(operation, transportName, destinationTag, contractTag, system, Stopwatch.GetElapsedTime(start).TotalSeconds, err);
            }
            else if (res.Result is { } pubResult)
            {
                RecordEnvelopeResult(
                    telemetry,
                    activity,
                    operation,
                    transportName,
                    destinationTag,
                    contractTag,
                    system,
                    start,
                    pubResult,
                    requireRouted: isSend || requireRoutedForPublish);
            }
        }
    }

    private static void FinishRemainingTelemetryWithException(
        MessagingTelemetry telemetry,
        IReadOnlyList<TransportBatchItem> items,
        Activity?[]? activities,
        long[]? startTimestamps,
        string transportName,
        string? system,
        int fromIndex,
        Exception ex)
    {
        if (!telemetry.Enabled)
        {
            return;
        }

        for (var i = fromIndex; i < items.Count; i++)
        {
            var item = items[i];
            var isSend = item.Destination is not null;
            var operation = isSend ? "send" : "publish";
            var contractTag = telemetry.ContractTag(item.Envelope.MessageType, item.Envelope.SchemaVersion);
            var destinationTag = isSend ? telemetry.DestinationTag(item.Destination!) : contractTag;
            var start = startTimestamps![i];
            var activity = activities?[i];

            MessagingTelemetry.SetError(activity, ex, MessagingTelemetry.PublishErrorStatusDescription);
            telemetry.RecordSent(operation, transportName, destinationTag, contractTag, system, Stopwatch.GetElapsedTime(start).TotalSeconds, ex);
        }
    }

    private static string ClassifyBatchFailureReason(Exception ex) => ex switch
    {
        TimeoutException => "timeout",
        MessagingException { InnerException: TimeoutException } => "timeout",
        MessageRejectedException => "rejected",
        UnroutableMessageException => "unroutable",
        TransportUnavailableException => "transport-unavailable",
        _ => "faulted",
    };
}
