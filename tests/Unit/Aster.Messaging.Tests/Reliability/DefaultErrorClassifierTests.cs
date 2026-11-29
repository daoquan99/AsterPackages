using System.Text.Json;
using Aster.Messaging.Sagas;

namespace Aster.Messaging.Tests.Reliability;

public sealed class DefaultErrorClassifierTests
{
    public static TheoryData<Exception> PermanentExceptions() =>
    [
        new MessageRejectedException("rejected"),
        new ArgumentException("bad arg"),
        new ArgumentNullException("param"),
        new ArgumentOutOfRangeException("param"),
        new FormatException("bad format"),
        new InvalidCastException("bad cast"),
        new NotSupportedException("not supported"),
        new NotImplementedException("not implemented"),
        new JsonException("bad json"),
        new MessagingConfigurationException(["config error"]),
        new UnsupportedTransportCapabilityException("unsupported"),
        new SagaEventNotAllowedException("event not allowed"),
        new SagaDataTooLargeException("too large"),
    ];

    [Theory]
    [MemberData(nameof(PermanentExceptions))]
    public void DefaultErrorClassifier_PermanentSet(Exception exception)
    {
        var disposition = DefaultErrorClassifier.Instance.Classify(exception);
        Assert.Equal(ErrorDisposition.Permanent, disposition);
    }

    [Fact]
    public void DefaultErrorClassifier_AggregateException_AllPermanent_IsPermanent()
    {
        var aggregate = new AggregateException(
            new ArgumentException("a"),
            new AggregateException(new FormatException("b"), new SagaEventNotAllowedException("c")));

        Assert.Equal(ErrorDisposition.Permanent, DefaultErrorClassifier.Instance.Classify(aggregate));
    }

    [Fact]
    public void DefaultErrorClassifier_AggregateException_WithTransientInner_IsTransient()
    {
        var aggregate = new AggregateException(
            new ArgumentException("a"),
            new TimeoutException("transient"));

        Assert.Equal(ErrorDisposition.Transient, DefaultErrorClassifier.Instance.Classify(aggregate));
    }

    [Fact]
    public void DefaultErrorClassifier_AggregateException_Empty_IsTransient()
    {
        var aggregate = new AggregateException();

        Assert.Equal(ErrorDisposition.Transient, DefaultErrorClassifier.Instance.Classify(aggregate));
    }

    [Theory]
    [MemberData(nameof(TransientExceptions))]
    public void DefaultErrorClassifier_UnknownIsTransient(Exception exception)
    {
        var disposition = DefaultErrorClassifier.Instance.Classify(exception);
        Assert.Equal(ErrorDisposition.Transient, disposition);
    }

    public static TheoryData<Exception> TransientExceptions() =>
    [
        new InvalidOperationException("transient"),
        new TimeoutException("timeout"),
        new IOException("io"),
        new SagaConcurrencyException("conflict"),
        new RequestTimeoutException("request timeout"),
        new MessagingException("generic messaging"),
    ];

    [Fact]
    public void DefaultErrorClassifier_NullException_ThrowsArgumentNullException()
    {
        Assert.Throws<ArgumentNullException>(() => DefaultErrorClassifier.Instance.Classify(null!));
    }
}
