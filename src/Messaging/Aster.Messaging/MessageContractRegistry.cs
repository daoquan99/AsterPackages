using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;

namespace Aster.Messaging;

internal sealed class MessageContractRegistry : IMessageContractRegistry
{
    private readonly FrozenDictionary<Type, MessageContract> _byType;
    private readonly FrozenDictionary<MessageContractId, MessageContract> _byId;
    private readonly MessageContract[] _contracts;

    public MessageContractRegistry(IEnumerable<MessageContract> contracts)
    {
        _contracts = contracts.ToArray();
        _byType = _contracts.ToFrozenDictionary(c => c.ClrType);
        _byId = _contracts.ToFrozenDictionary(c => c.Id);
    }

    public IReadOnlyCollection<MessageContract> Contracts => _contracts;

    public bool TryGetByType(Type clrType, [NotNullWhen(true)] out MessageContract? contract)
    {
        ArgumentNullException.ThrowIfNull(clrType);
        return _byType.TryGetValue(clrType, out contract);
    }

    public bool TryGetByName(string name, int version, [NotNullWhen(true)] out MessageContract? contract)
    {
        ArgumentNullException.ThrowIfNull(name);
        return _byId.TryGetValue(new MessageContractId(name, version), out contract);
    }
}
