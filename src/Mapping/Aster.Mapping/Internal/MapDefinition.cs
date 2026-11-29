using System.Linq.Expressions;
using System.Reflection;

namespace Aster.Mapping.Internal;

internal sealed class MapDefinition
{
    private readonly Dictionary<string, MemberRule> _rules = new(StringComparer.Ordinal);
    private readonly List<string> _configErrors = [];

    public MapDefinition(Type sourceType, Type destinationType, MapDefinition? reverseOf = null)
    {
        SourceType = sourceType;
        DestinationType = destinationType;
        ReverseOf = reverseOf;
    }

    public Type SourceType { get; }

    public Type DestinationType { get; }

    public MapDefinition? ReverseOf { get; }

    public MapKey Key => new(SourceType, DestinationType);

    public IReadOnlyDictionary<string, MemberRule> Rules => _rules;

    public IReadOnlyList<string> ConfigErrors => _configErrors;

    public void AddMapFrom(PropertyInfo destinationProperty, LambdaExpression sourceExpression)
    {
        if (!_rules.TryAdd(destinationProperty.Name, new MemberRule(destinationProperty, MemberRuleKind.MapFrom, sourceExpression)))
        {
            _configErrors.Add(
                $"{TypeNameFormatter.Format(SourceType)} -> {TypeNameFormatter.Format(DestinationType)}: duplicate configuration for destination member '{destinationProperty.Name}'.");
        }
    }

    public void AddIgnore(PropertyInfo destinationProperty)
    {
        if (!_rules.TryAdd(destinationProperty.Name, new MemberRule(destinationProperty, MemberRuleKind.Ignore, null)))
        {
            _configErrors.Add(
                $"{TypeNameFormatter.Format(SourceType)} -> {TypeNameFormatter.Format(DestinationType)}: duplicate configuration for destination member '{destinationProperty.Name}'.");
        }
    }

    public void AddConfigError(string message) => _configErrors.Add(message);
}
