using System.Linq.Expressions;
using System.Reflection;

namespace Aster.Mapping.Internal;

internal enum MemberRuleKind
{
    MapFrom,
    Ignore,
}

internal sealed class MemberRule
{
    public MemberRule(PropertyInfo destinationProperty, MemberRuleKind kind, LambdaExpression? sourceExpression)
    {
        DestinationProperty = destinationProperty;
        Kind = kind;
        SourceExpression = sourceExpression;
    }

    public PropertyInfo DestinationProperty { get; }

    public MemberRuleKind Kind { get; }

    public LambdaExpression? SourceExpression { get; }
}
