using System.Diagnostics.CodeAnalysis;

namespace Aster.Messaging;

/// <summary>
/// Associates a versioned <see cref="MessageContractId"/> with its corresponding CLR message type.
/// </summary>
/// <param name="Id">The versioned contract identifier.</param>
/// <param name="ClrType">The CLR type representing the message payload.</param>
public sealed record MessageContract(MessageContractId Id, Type ClrType);

/// <summary>
/// Provides allow-listed lookup of registered message contracts by CLR type or by logical name and version.
/// </summary>
public interface IMessageContractRegistry
{
    /// <summary>
    /// Gets all message contracts registered in the allow-list.
    /// </summary>
    IReadOnlyCollection<MessageContract> Contracts { get; }

    /// <summary>
    /// Attempts to find a registered contract for the given CLR type.
    /// </summary>
    /// <param name="clrType">The CLR message type to look up.</param>
    /// <param name="contract">When this method returns <see langword="true"/>, contains the matching contract.</param>
    /// <returns><see langword="true"/> if a contract is registered for <paramref name="clrType"/>; otherwise <see langword="false"/>.</returns>
    bool TryGetByType(Type clrType, [NotNullWhen(true)] out MessageContract? contract);

    /// <summary>
    /// Attempts to find a registered contract for the given logical message name and schema version.
    /// </summary>
    /// <param name="name">The logical message contract name.</param>
    /// <param name="version">The schema version.</param>
    /// <param name="contract">When this method returns <see langword="true"/>, contains the matching contract.</param>
    /// <returns><see langword="true"/> if a matching contract exists; otherwise <see langword="false"/>.</returns>
    bool TryGetByName(string name, int version, [NotNullWhen(true)] out MessageContract? contract);
}

/// <summary>
/// Serializes and deserializes message payloads for transport envelopes.
/// </summary>
public interface IMessageSerializer
{
    /// <summary>
    /// Gets the MIME content type produced and accepted by this serializer (for example, <c>application/json</c>).
    /// </summary>
    string ContentType { get; }

    /// <summary>
    /// Serializes a message instance into a byte sequence.
    /// </summary>
    /// <param name="message">The message instance to serialize.</param>
    /// <param name="messageType">The CLR type of the message.</param>
    /// <returns>The serialized payload bytes.</returns>
    ReadOnlyMemory<byte> Serialize(object message, Type messageType);

    /// <summary>
    /// Deserializes payload bytes into an instance of the allow-listed <paramref name="messageType"/>.
    /// </summary>
    /// <param name="body">The serialized payload bytes.</param>
    /// <param name="messageType">The target CLR type from the contract registry.</param>
    /// <returns>The deserialized message instance.</returns>
    object Deserialize(ReadOnlyMemory<byte> body, Type messageType);
}
