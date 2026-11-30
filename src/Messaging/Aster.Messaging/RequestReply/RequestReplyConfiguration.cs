using System.Globalization;

namespace Aster.Messaging.RequestReply;

internal sealed record RawRequestClientRegistration(
    Type RequestType,
    Type ResponseType,
    Action<RequestClientOptions> Configure);

internal sealed record RequestClientRegistration(
    Type RequestType,
    Type ResponseType,
    string Destination,
    string TransportName,
    TimeSpan DefaultTimeout,
    MessageContractId RequestContractId,
    MessageContractId ResponseContractId);

internal static class RequestReplyAddressValidator
{
    public const string ReplyAddressPrefix = "aster.reply.";
    public const int ExpectedReplyAddressLength = 12 + 32; // "aster.reply." + 32 lowercase hex chars

    public static readonly TimeSpan MinTimeout = TimeSpan.FromSeconds(1);
    public static readonly TimeSpan MaxTimeout = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Validates that <paramref name="address"/> is a valid <see cref="EndpointAddress"/> and strictly matches
    /// <c>^aster\.reply\.[0-9a-f]{32}$</c> (preventing confused-deputy replies to regular endpoints).
    /// </summary>
    public static bool IsValidTemporaryReplyAddress(string? address)
    {
        if (address is not { Length: ExpectedReplyAddressLength })
        {
            return false;
        }

        if (!address.StartsWith(ReplyAddressPrefix, StringComparison.Ordinal))
        {
            return false;
        }

        var hexSpan = address.AsSpan(ReplyAddressPrefix.Length);
        for (var i = 0; i < hexSpan.Length; i++)
        {
            var c = hexSpan[i];
            var isLowerHex = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
            if (!isLowerHex)
            {
                return false;
            }
        }

        try
        {
            _ = new EndpointAddress(address);
            return true;
        }
        catch (ArgumentException)
        {
            return false;
        }
    }

    public static void ValidateTimeout(TimeSpan timeout, string paramName)
    {
        if (timeout < MinTimeout || timeout > MaxTimeout)
        {
            throw new ArgumentOutOfRangeException(
                paramName,
                timeout,
                string.Format(
                    CultureInfo.InvariantCulture,
                    "Request timeout must be between {0} and {1} (actual: {2}).",
                    MinTimeout,
                    MaxTimeout,
                    timeout));
        }
    }
}

internal static class RequestReplyConfigurationValidator
{
    public static IReadOnlyList<RequestClientRegistration> Validate(
        IReadOnlyList<RawRequestClientRegistration> rawRegistrations,
        IReadOnlyDictionary<string, TransportRegistration> transportMap,
        int validTransportCount,
        string defaultTransport,
        Func<Type, string, MessageContract?> registerContractType,
        Func<string?, bool> isValidEndpointName,
        List<string> errors)
    {
        var results = new List<RequestClientRegistration>(rawRegistrations.Count);
        var seenPairs = new HashSet<(Type RequestType, Type ResponseType)>();

        foreach (var raw in rawRegistrations)
        {
            if (!seenPairs.Add((raw.RequestType, raw.ResponseType)))
            {
                errors.Add(
                    $"Request client for pair ({raw.RequestType.FullName}, {raw.ResponseType.FullName}) is registered more than once.");
                continue;
            }

            var reqContract = registerContractType(
                raw.RequestType,
                $"RequestClient<{raw.RequestType.Name}, {raw.ResponseType.Name}> request");
            var respContract = registerContractType(
                raw.ResponseType,
                $"RequestClient<{raw.RequestType.Name}, {raw.ResponseType.Name}> response");

            var options = new RequestClientOptions();
            try
            {
                raw.Configure(options);
            }
            catch (Exception)
            {
                errors.Add(
                    $"AddRequestClient<{raw.RequestType.Name}, {raw.ResponseType.Name}> configuration callback failed.");
                continue;
            }

            if (string.IsNullOrWhiteSpace(options.Destination) || !isValidEndpointName(options.Destination))
            {
                errors.Add(
                    $"RequestClient<{raw.RequestType.Name}, {raw.ResponseType.Name}> Destination '{options.Destination}' is not a valid endpoint address.");
            }

            if (options.DefaultTimeout < RequestReplyAddressValidator.MinTimeout
                || options.DefaultTimeout > RequestReplyAddressValidator.MaxTimeout)
            {
                errors.Add(
                    $"RequestClient<{raw.RequestType.Name}, {raw.ResponseType.Name}> DefaultTimeout must be between 1 second and 5 minutes (actual: {options.DefaultTimeout}).");
            }

            string? resolvedTransport = null;
            if (options.Transport is not null)
            {
                if (string.IsNullOrWhiteSpace(options.Transport) || !transportMap.TryGetValue(options.Transport, out var reg))
                {
                    errors.Add(
                        $"RequestClient<{raw.RequestType.Name}, {raw.ResponseType.Name}> references unknown transport '{options.Transport}'.");
                }
                else
                {
                    resolvedTransport = reg.Name;
                }
            }
            else if (!string.IsNullOrEmpty(defaultTransport))
            {
                resolvedTransport = defaultTransport;
            }
            else if (validTransportCount > 1)
            {
                errors.Add(
                    $"RequestClient<{raw.RequestType.Name}, {raw.ResponseType.Name}> must explicitly specify Transport when multiple transports are registered and no default transport is configured.");
            }

            if (reqContract is null
                || respContract is null
                || resolvedTransport is null
                || string.IsNullOrWhiteSpace(options.Destination)
                || !isValidEndpointName(options.Destination))
            {
                continue;
            }

            results.Add(new RequestClientRegistration(
                raw.RequestType,
                raw.ResponseType,
                options.Destination,
                resolvedTransport,
                options.DefaultTimeout,
                reqContract.Id,
                respContract.Id));
        }

        return results;
    }
}
