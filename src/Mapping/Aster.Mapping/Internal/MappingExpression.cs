using System.Linq.Expressions;
using System.Reflection;

namespace Aster.Mapping.Internal;

internal sealed class MappingExpression<TSource, TDestination> : IMappingExpression<TSource, TDestination>
{
    private readonly MappingConfiguration _configuration;
    private readonly MapDefinition _definition;

    public MappingExpression(MappingConfiguration configuration, MapDefinition definition)
    {
        _configuration = configuration;
        _definition = definition;
    }

    public IMappingExpression<TSource, TDestination> ForMember<TMember>(
        Expression<Func<TDestination, TMember>> destinationMember,
        Action<IMemberConfiguration<TSource, TMember>> configure)
    {
        _configuration.ThrowIfBuilt();
        ArgumentNullException.ThrowIfNull(destinationMember);
        ArgumentNullException.ThrowIfNull(configure);

        var property = ExtractDirectProperty(destinationMember, nameof(destinationMember));
        var memberConfig = new MemberConfiguration<TSource, TMember>();
        configure(memberConfig);

        if (memberConfig.HasDuplicateMapFrom)
        {
            _definition.AddConfigError(
                $"{TypeNameFormatter.Format(typeof(TSource))} -> {TypeNameFormatter.Format(typeof(TDestination))}: MapFrom was called multiple times for destination member '{property.Name}'.");
        }
        else if (memberConfig.SourceExpression is null)
        {
            _definition.AddConfigError(
                $"{TypeNameFormatter.Format(typeof(TSource))} -> {TypeNameFormatter.Format(typeof(TDestination))}: ForMember for '{property.Name}' did not call MapFrom.");
        }
        else
        {
            _definition.AddMapFrom(property, memberConfig.SourceExpression);
        }

        return this;
    }

    public IMappingExpression<TSource, TDestination> Ignore<TMember>(
        Expression<Func<TDestination, TMember>> destinationMember)
    {
        _configuration.ThrowIfBuilt();
        ArgumentNullException.ThrowIfNull(destinationMember);

        var property = ExtractDirectProperty(destinationMember, nameof(destinationMember));
        _definition.AddIgnore(property);
        return this;
    }

    public IMappingExpression<TDestination, TSource> ReverseMap()
    {
        _configuration.ThrowIfBuilt();
        return _configuration.RegisterReverseMap<TDestination, TSource>(_definition);
    }

    private static PropertyInfo ExtractDirectProperty<TMember>(
        Expression<Func<TDestination, TMember>> expression,
        string paramName)
    {
        var parameter = expression.Parameters[0];
        if (expression.Body is MemberExpression memberExpr
            && memberExpr.Expression == parameter
            && memberExpr.Member is PropertyInfo property)
        {
            return property;
        }

        throw new ArgumentException(
            $"Expression must select a direct property on '{TypeNameFormatter.Format(typeof(TDestination))}'.",
            paramName);
    }
}

internal sealed class MemberConfiguration<TSource, TMember> : IMemberConfiguration<TSource, TMember>
{
    public LambdaExpression? SourceExpression { get; private set; }

    public bool HasDuplicateMapFrom { get; private set; }

    public void MapFrom<TSourceMember>(Expression<Func<TSource, TSourceMember>> sourceMember)
    {
        ArgumentNullException.ThrowIfNull(sourceMember);
        if (SourceExpression is not null)
        {
            HasDuplicateMapFrom = true;
            return;
        }

        SourceExpression = sourceMember;
    }
}
