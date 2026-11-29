namespace Aster.Mapping.Internal;

internal sealed class ConverterEntry
{
    public ConverterEntry(Type sourceType, Type destinationType, Delegate invokeDelegate)
    {
        SourceType = sourceType;
        DestinationType = destinationType;
        InvokeDelegate = invokeDelegate;
    }

    public Type SourceType { get; }

    public Type DestinationType { get; }

    public Delegate InvokeDelegate { get; }
}
