using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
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

    internal Task PublishBatchAsync<TMessage>(
        IReadOnlyList<TMessage> messages,
        Func<TMessage, PublishOptions?>? options,
        Func<TMessage, string> transportSelector,
        bool allowWhileStopping,
        CancellationToken cancellationToken)
        where TMessage : notnull =>
        PublishBatchAsync(messages, options, fixedTransportName: null, transportSelector, allowWhileStopping, cancellationToken);

    internal Task PublishBatchAsync<TMessage>(
        IReadOnlyList<TMessage> messages,
        Func<TMessage, PublishOptions?>? options,
        string? fixedTransportName,
        Func<TMessage, string>? transportSelector,
        bool allowWhileStopping,
        CancellationToken cancellationToken)
        where TMessage : notnull
    {
        if (messages is null)
        {
            return Task.FromException(new ArgumentNullException(nameof(messages)));
        }

        if (fixedTransportName is null && transportSelector is null)
        {
            return Task.FromException(new ArgumentNullException(nameof(transportSelector)));
        }

        if (messages.Count is 0 or > TransportBatch.MaxItems)
        {
            return Task.FromException(new ArgumentOutOfRangeException(
                nameof(messages),
                messages.Count,
                $"PublishBatch accepts between 1 and {TransportBatch.MaxItems} messages."));
        }

        var count = messages.Count;
        string? canonicalTransport = fixedTransportName;
        IMessageTransport? transport;
        try
        {
            transport = canonicalTransport is not null
                ? GetTransportForPublish(canonicalTransport, allowWhileStopping)
                : null;
        }
        catch (Exception ex)
        {
            return Task.FromException(ex);
        }

        var telemetry = _telemetry;
        var telemetryEnabled = telemetry.Enabled;
        var transportItems = new TransportBatchItem[count];
        var contractIds = telemetryEnabled ? new MessageContractId[count] : null;
        var serializer = _config.Serializer;
        var contentType = serializer.ContentType;
        var contentTypeValidated = _hasValidatedContentType && ReferenceEquals(contentType, _validatedContentType);
        var maxBodyBytes = _config.MaxMessageBodyBytes;
        var timeProvider = _timeProvider;
        Type? lastRuntimeType = null;
        MessageContractId lastContractId = default;

        try
        {
            var outerActivity = options is null ? Activity.Current : null;
            if (fixedTransportName is not null && options is null && outerActivity is null)
            {
                for (var i = 0; i < count; i++)
                {
                    var msg = messages[i];
                    if (msg is null)
                    {
                        throw new ArgumentNullException(nameof(messages), $"Message at index {i} is null.");
                    }

                    var runtimeType = msg.GetType();
                    MessageContractId contractId;
                    if (runtimeType == lastRuntimeType)
                    {
                        contractId = lastContractId;
                    }
                    else
                    {
                        contractId = ResolveOutgoingContractId(msg, runtimeType);
                        lastRuntimeType = runtimeType;
                        lastContractId = contractId;
                    }

                    var envelope = BuildFastOutgoingEnvelope(
                        msg,
                        runtimeType,
                        contractId,
                        serializer,
                        contentType,
                        ref contentTypeValidated,
                        maxBodyBytes,
                        timeProvider);

                    transportItems[i] = new TransportBatchItem(envelope, Destination: null);
                    if (contractIds is not null)
                    {
                        contractIds[i] = contractId;
                    }
                }
            }
            else
            {
                HashSet<string>? seenMessageIds = null;
                var transportMaxHeaders = transport?.Capabilities.MaxHeaderCount;

                for (var i = 0; i < count; i++)
                {
                    var msg = messages[i];
                    if (msg is null)
                    {
                        throw new ArgumentNullException(nameof(messages), $"Message at index {i} is null.");
                    }

                    if (fixedTransportName is null)
                    {
                        var itemTransport = ResolveTransportName(transportSelector!(msg));
                        if (canonicalTransport is null)
                        {
                            canonicalTransport = itemTransport;
                            transport = GetTransportForPublish(canonicalTransport, allowWhileStopping);
                            transportMaxHeaders = transport.Capabilities.MaxHeaderCount;
                        }
                        else if (!string.Equals(canonicalTransport, itemTransport, StringComparison.OrdinalIgnoreCase))
                        {
                            throw new ArgumentException("All messages in a batch must target the same transport.");
                        }
                    }

                    var itemOptions = options?.Invoke(msg);
                    var runtimeType = msg.GetType();
                    MessageContractId contractId;
                    if (runtimeType == lastRuntimeType)
                    {
                        contractId = lastContractId;
                    }
                    else
                    {
                        contractId = ResolveOutgoingContractId(msg, runtimeType);
                        lastRuntimeType = runtimeType;
                        lastContractId = contractId;
                    }

                    var currentActivity = options is null ? outerActivity : Activity.Current;
                    var envelope = BuildOutgoingEnvelopeCore(
                        msg,
                        runtimeType,
                        contractId,
                        itemOptions,
                        transportMaxHeaders,
                        serializer,
                        contentType,
                        ref contentTypeValidated,
                        maxBodyBytes,
                        timeProvider,
                        currentActivity);

                    if (seenMessageIds is null && itemOptions?.MessageId is not null)
                    {
                        seenMessageIds = new HashSet<string>(count, StringComparer.Ordinal);
                        for (var j = 0; j < i; j++)
                        {
                            seenMessageIds.Add(transportItems[j].Envelope.MessageId);
                        }
                    }

                    if (seenMessageIds is not null && !seenMessageIds.Add(envelope.MessageId))
                    {
                        throw new ArgumentException($"Duplicate MessageId '{envelope.MessageId}' in batch.", nameof(messages));
                    }

                    transportItems[i] = new TransportBatchItem(envelope, Destination: null);
                    if (contractIds is not null)
                    {
                        contractIds[i] = contractId;
                    }
                }
            }
        }
        catch (Exception ex)
        {
            return Task.FromException(ex);
        }

        Activity?[]? activities = null;
        long[]? startTimestamps = null;
        if (telemetryEnabled)
        {
            activities = new Activity?[count];
            startTimestamps = new long[count];
            var system = transport!.Capabilities.MessagingSystem;
            var outerActivity = Activity.Current;
            try
            {
                for (var i = 0; i < count; i++)
                {
                    Activity.Current = outerActivity;
                    var envelope = transportItems[i].Envelope;
                    var contractId = contractIds![i];
                    var contractTag = telemetry.ContractTag(contractId);
                    var act = telemetry.StartProducer("publish", contractId.ToString(), canonicalTransport!, contractTag, contractTag, system);
                    if (act is not null)
                    {
                        activities[i] = act;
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
                            transportItems[i] = new TransportBatchItem(envelope, Destination: null);
                        }

                        MessagingTelemetry.EnrichProducer(act, envelope);
                    }

                    startTimestamps[i] = Stopwatch.GetTimestamp();
                }
            }
            finally
            {
                Activity.Current = outerActivity;
            }
        }

        if (!telemetryEnabled && transport!.Publisher is ITransportBatchPublisher nativeBatch)
        {
            return ExecuteNativeBatchPublishAsync(canonicalTransport!, nativeBatch, transportItems, cancellationToken);
        }

        var batchTask = ExecuteBatchCoreAsync(
            canonicalTransport!,
            transport!,
            transportItems,
            activities,
            startTimestamps,
            rethrowTransportUnavailable: false,
            requireRoutedForPublish: true,
            cancellationToken);

        if (batchTask.IsCompletedSuccessfully)
        {
            return CompleteNativeBatchPublishWithValidation(canonicalTransport!, transportItems, batchTask.Result);
        }

        return AwaitPublishBatchResultsAsync(canonicalTransport!, transportItems, batchTask);
    }

    private MessageContractId ResolveOutgoingContractId(object message, Type runtimeType)
    {
        if (_config.Registry.TryGetByType(runtimeType, out var registeredContract))
        {
            return registeredContract.Id;
        }

        var contractId = GetContractId(runtimeType);
        if (!contractId.HasValue)
        {
            throw new ArgumentException(
                $"Message type '{runtimeType.FullName}' must be decorated with [{nameof(AsterMessageAttribute)}].",
                nameof(message));
        }

        if (_config.Registry.TryGetByName(contractId.Value.Name, contractId.Value.Version, out var registered)
            && registered.ClrType != runtimeType)
        {
            throw new ArgumentException(
                $"Message contract '{contractId.Value}' is registered for CLR type '{registered.ClrType.FullName}', not '{runtimeType.FullName}'.",
                nameof(message));
        }

        return contractId.Value;
    }

    private static ArgumentException CreateBodyTooLargeException(int bodyLength, int maxBodyBytes, string paramName) =>
        new($"Message body size ({bodyLength} bytes) exceeds MaxMessageBodyBytes ({maxBodyBytes}).", paramName);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private MessageEnvelope BuildFastOutgoingEnvelope(
        object message,
        Type runtimeType,
        MessageContractId contractId,
        IMessageSerializer serializer,
        string contentType,
        ref bool contentTypeValidated,
        int maxBodyBytes,
        TimeProvider timeProvider)
    {
        var body = serializer.Serialize(message, runtimeType);
        if (body.Length > maxBodyBytes)
        {
            throw CreateBodyTooLargeException(body.Length, maxBodyBytes, "envelope");
        }

        if (!contentTypeValidated)
        {
            EnvelopeValidation.ValidateContentType(contentType);
            _validatedContentType = contentType;
            _hasValidatedContentType = true;
            contentTypeValidated = true;
        }

        var nowUtc = timeProvider.GetUtcNow();
        var messageId = GenerateMessageId(nowUtc);

        return new MessageEnvelope(
            MessageId: messageId,
            MessageType: contractId.Name,
            SchemaVersion: contractId.Version,
            ContentType: contentType,
            CreatedAtUtc: nowUtc,
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: EmptyHeaders,
            Body: body);
    }

    private MessageEnvelope BuildOutgoingEnvelopeCore(
        object message,
        Type runtimeType,
        MessageContractId contractId,
        MessageOptions? options,
        int? transportMaxHeaders,
        IMessageSerializer serializer,
        string contentType,
        ref bool contentTypeValidated,
        int maxBodyBytes,
        TimeProvider timeProvider,
        Activity? activity,
        bool forceGeneratedMessageId = false)
    {
        if (options is null && activity is null)
        {
            return BuildFastOutgoingEnvelope(
                message,
                runtimeType,
                contractId,
                serializer,
                contentType,
                ref contentTypeValidated,
                maxBodyBytes,
                timeProvider);
        }

        var body = serializer.Serialize(message, runtimeType);
        var nowUtc = timeProvider.GetUtcNow();
        var userMessageId = forceGeneratedMessageId ? null : options?.MessageId;
        var messageId = userMessageId ?? GenerateMessageId(nowUtc);

        string? traceParent = null;
        string? traceState = null;
        if (activity is { IdFormat: ActivityIdFormat.W3C })
        {
            traceParent = activity.Id;
            // NIT9: tracestate longer than 512 characters is not propagated; baggage is never read or written.
            if (!string.IsNullOrEmpty(activity.TraceStateString) && activity.TraceStateString.Length <= MessagingTelemetry.MaxTraceStateLength)
            {
                traceState = activity.TraceStateString;
            }
        }

        var optionHeaderCount = options?.Headers.Count ?? 0;
        IReadOnlyDictionary<string, string> headersCopy;
        var hasHeaders = optionHeaderCount > 0 || traceState is not null;
        if (!hasHeaders)
        {
            headersCopy = EmptyHeaders;
        }
        else
        {
            var dict = new Dictionary<string, string>(optionHeaderCount + (traceState is not null ? 1 : 0), StringComparer.Ordinal);
            if (optionHeaderCount > 0)
            {
                foreach (var kvp in options!.Headers)
                {
                    if (kvp.Key is null)
                    {
                        throw new ArgumentException("Header key cannot be null.", nameof(options));
                    }

                    if (EnvelopeValidation.IsReservedUserHeader(kvp.Key))
                    {
                        throw new ArgumentException($"Header key '{kvp.Key}' is reserved and cannot be used in MessageOptions.Headers.", nameof(options));
                    }

                    if (kvp.Value is null)
                    {
                        throw new ArgumentException("Header value cannot be null.", nameof(options));
                    }

                    dict[kvp.Key] = kvp.Value;
                }
            }

            if (traceState is not null)
            {
                dict["tracestate"] = traceState;
            }

            headersCopy = dict;
        }

        var envelope = new MessageEnvelope(
            MessageId: messageId,
            MessageType: contractId.Name,
            SchemaVersion: contractId.Version,
            ContentType: contentType,
            CreatedAtUtc: nowUtc,
            CorrelationId: options?.CorrelationId,
            CausationId: options?.CausationId,
            TraceParent: traceParent,
            TenantId: options?.TenantId,
            PartitionKey: options?.PartitionKey,
            Headers: headersCopy,
            Body: body);

        EnvelopeValidation.ValidateBuiltOutgoing(
            envelope,
            maxBodyBytes,
            transportMaxHeaders,
            validateMessageId: userMessageId is not null,
            validateContentType: !contentTypeValidated,
            validateHeaders: hasHeaders);

        if (!contentTypeValidated)
        {
            _validatedContentType = contentType;
            _hasValidatedContentType = true;
            contentTypeValidated = true;
        }

        return envelope;
    }

    private Task ExecuteNativeBatchPublishAsync(
        string transportName,
        ITransportBatchPublisher nativeBatch,
        TransportBatchItem[] transportItems,
        CancellationToken cancellationToken)
    {
        var count = transportItems.Length;
        Task<IReadOnlyList<TransportBatchResult>> nativeTask;
        try
        {
            nativeTask = nativeBatch.PublishBatch(transportItems, cancellationToken);
        }
        catch (Exception ex)
        {
            if (ex is OperationCanceledException && cancellationToken.IsCancellationRequested)
            {
                return Task.FromCanceled(cancellationToken);
            }

            var errResults = HandleNativeBatchException(ex, transportName, count, rethrowTransportUnavailable: false, cancellationToken);
            return CompleteNativeBatchPublishWithValidation(transportName, transportItems, errResults);
        }

        if (nativeTask.IsCompletedSuccessfully)
        {
            var nativeResults = nativeTask.Result;
            if (nativeResults is TransportBatchResult[] array && array.Length == count)
            {
                for (var i = 0; i < array.Length; i++)
                {
                    var r = array[i];
                    if (r is null || r.Result is not { Routed: true, Confirmed: true })
                    {
                        return CompleteNativeBatchPublishWithValidation(
                            transportName,
                            transportItems,
                            NormalizeNativeBatchResults(transportName, count, nativeResults));
                    }
                }

                return Task.CompletedTask;
            }

            return CompleteNativeBatchPublishWithValidation(
                transportName,
                transportItems,
                NormalizeNativeBatchResults(transportName, count, nativeResults));
        }

        return AwaitNativeBatchPublishAsync(transportName, transportItems, nativeTask, cancellationToken);
    }

    private Task CompleteNativeBatchPublishWithValidation(
        string canonicalTransport,
        TransportBatchItem[] transportItems,
        IReadOnlyList<TransportBatchResult> results)
    {
        try
        {
            ValidateAndThrowBatchFailures(canonicalTransport, transportItems, results);
            return Task.CompletedTask;
        }
        catch (Exception ex)
        {
            return Task.FromException(ex);
        }
    }

    private async Task AwaitNativeBatchPublishAsync(
        string transportName,
        TransportBatchItem[] transportItems,
        Task<IReadOnlyList<TransportBatchResult>> nativeTask,
        CancellationToken cancellationToken)
    {
        IReadOnlyList<TransportBatchResult> nativeResults;
        try
        {
            nativeResults = await nativeTask.ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            var errResults = HandleNativeBatchException(ex, transportName, transportItems.Length, rethrowTransportUnavailable: false, cancellationToken);
            ValidateAndThrowBatchFailures(transportName, transportItems, errResults);
            return;
        }

        if (nativeResults is TransportBatchResult[] array && array.Length == transportItems.Length)
        {
            for (var i = 0; i < array.Length; i++)
            {
                var r = array[i];
                if (r is null || r.Result is not { Routed: true, Confirmed: true })
                {
                    var normalized = NormalizeNativeBatchResults(transportName, transportItems.Length, nativeResults);
                    ValidateAndThrowBatchFailures(transportName, transportItems, normalized);
                    return;
                }
            }

            return;
        }

        var fallbackNormalized = NormalizeNativeBatchResults(transportName, transportItems.Length, nativeResults);
        ValidateAndThrowBatchFailures(transportName, transportItems, fallbackNormalized);
    }

    private async Task AwaitPublishBatchResultsAsync(
        string canonicalTransport,
        TransportBatchItem[] transportItems,
        Task<IReadOnlyList<TransportBatchResult>> batchTask)
    {
        var results = await batchTask.ConfigureAwait(false);
        ValidateAndThrowBatchFailures(canonicalTransport, transportItems, results);
    }

    private void ValidateAndThrowBatchFailures(
        string canonicalTransport,
        TransportBatchItem[] transportItems,
        IReadOnlyList<TransportBatchResult> results)
    {
        List<BatchPublishFailure>? failures = null;
        for (var i = 0; i < results.Count; i++)
        {
            var r = results[i];
            if (r.Result is { Routed: true, Confirmed: true })
            {
                continue;
            }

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
            MessagingRuntimeLog.BatchPublishPartiallyFailed(_logger, canonicalTransport, failures.Count, transportItems.Length);
            throw new BatchPublishException(
                "One or more messages in the batch failed to publish.",
                failures,
                transportItems.Length - failures.Count);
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

    private Task<IReadOnlyList<TransportBatchResult>> ExecuteBatchCoreAsync(
        string transportName,
        IMessageTransport transport,
        IReadOnlyList<TransportBatchItem> items,
        Activity?[]? activities,
        long[]? startTimestamps,
        bool rethrowTransportUnavailable,
        bool requireRoutedForPublish,
        CancellationToken cancellationToken)
    {
        if (!_telemetry.Enabled && transport.Publisher is ITransportBatchPublisher nativeBatch)
        {
            Task<IReadOnlyList<TransportBatchResult>> nativeTask;
            try
            {
                nativeTask = nativeBatch.PublishBatch(items, cancellationToken);
            }
            catch (Exception ex)
            {
                if (ex is OperationCanceledException && cancellationToken.IsCancellationRequested)
                {
                    return Task.FromCanceled<IReadOnlyList<TransportBatchResult>>(cancellationToken);
                }

                if (ex is TransportUnavailableException && rethrowTransportUnavailable)
                {
                    return Task.FromException<IReadOnlyList<TransportBatchResult>>(ex);
                }

                if (ex is InvalidOperationException && rethrowTransportUnavailable)
                {
                    return Task.FromException<IReadOnlyList<TransportBatchResult>>(
                        new TransportUnavailableException($"Transport '{transportName}' is not currently ready to accept publish operations.", ex));
                }

                return Task.FromResult<IReadOnlyList<TransportBatchResult>>(
                    HandleNativeBatchException(ex, transportName, items.Count, rethrowTransportUnavailable, cancellationToken));
            }

            if (nativeTask.IsCompletedSuccessfully)
            {
                return Task.FromResult<IReadOnlyList<TransportBatchResult>>(
                    NormalizeNativeBatchResults(transportName, items.Count, nativeTask.Result));
            }

            return AwaitNativeBatchNoTelemetryAsync(transportName, items.Count, nativeTask, rethrowTransportUnavailable, cancellationToken);
        }

        return ExecuteBatchCoreSlowAsync(
            transportName,
            transport,
            items,
            activities,
            startTimestamps,
            rethrowTransportUnavailable,
            requireRoutedForPublish,
            cancellationToken);
    }

    private static async Task<IReadOnlyList<TransportBatchResult>> AwaitNativeBatchNoTelemetryAsync(
        string transportName,
        int count,
        Task<IReadOnlyList<TransportBatchResult>> nativeTask,
        bool rethrowTransportUnavailable,
        CancellationToken cancellationToken)
    {
        IReadOnlyList<TransportBatchResult> nativeResults;
        try
        {
            nativeResults = await nativeTask.ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            return HandleNativeBatchException(ex, transportName, count, rethrowTransportUnavailable, cancellationToken);
        }

        return NormalizeNativeBatchResults(transportName, count, nativeResults);
    }

    private static TransportBatchResult[] HandleNativeBatchException(
        Exception ex,
        string transportName,
        int count,
        bool rethrowTransportUnavailable,
        CancellationToken cancellationToken)
    {
        if (ex is OperationCanceledException && cancellationToken.IsCancellationRequested)
        {
            ExceptionDispatchInfo.Throw(ex);
        }

        if (ex is TransportUnavailableException && rethrowTransportUnavailable)
        {
            ExceptionDispatchInfo.Throw(ex);
        }

        if (ex is InvalidOperationException && rethrowTransportUnavailable)
        {
            throw new TransportUnavailableException($"Transport '{transportName}' is not currently ready to accept publish operations.", ex);
        }

        var wrapped = ex is InvalidOperationException
            ? new TransportUnavailableException($"Transport '{transportName}' is not currently ready to accept publish operations.", ex)
            : ex;
        var results = new TransportBatchResult[count];
        var errResult = new TransportBatchResult(wrapped);
        Array.Fill(results, errResult);
        return results;
    }

    private static TransportBatchResult[] NormalizeNativeBatchResults(
        string transportName,
        int count,
        IReadOnlyList<TransportBatchResult>? nativeResults)
    {
        if (nativeResults is null || nativeResults.Count != count)
        {
            var mismatch = new TransportUnavailableException(
                $"Transport '{transportName}' returned {nativeResults?.Count ?? 0} batch result(s) when {count} were expected.");
            var results = new TransportBatchResult[count];
            Array.Fill(results, new TransportBatchResult(mismatch));
            return results;
        }

        if (nativeResults is TransportBatchResult[] array)
        {
            TransportBatchResult[]? copiedArray = null;
            TransportUnavailableException? nullElementError = null;
            for (var i = 0; i < array.Length; i++)
            {
                if (array[i] is null)
                {
                    if (copiedArray is null)
                    {
                        copiedArray = new TransportBatchResult[count];
                        Array.Copy(array, copiedArray, count);
                        nullElementError = new TransportUnavailableException(
                            $"Transport '{transportName}' returned a null batch result.");
                    }

                    copiedArray[i] = new TransportBatchResult(nullElementError!);
                }
            }

            return copiedArray ?? array;
        }

        var copied = new TransportBatchResult[count];
        TransportUnavailableException? nullError = null;
        for (var i = 0; i < count; i++)
        {
            var itemResult = nativeResults[i];
            if (itemResult is null)
            {
                nullError ??= new TransportUnavailableException(
                    $"Transport '{transportName}' returned a null batch result.");
                copied[i] = new TransportBatchResult(nullError);
            }
            else
            {
                copied[i] = itemResult;
            }
        }

        return copied;
    }

    private async Task<IReadOnlyList<TransportBatchResult>> ExecuteBatchCoreSlowAsync(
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
