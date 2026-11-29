namespace Aster.Mapping;

/// <summary>
/// Exception thrown when an object mapping operation fails at runtime.
/// </summary>
public sealed class MappingException : Exception
{
    /// <summary>
    /// Initializes a new instance of the <see cref="MappingException"/> class.
    /// </summary>
    public MappingException()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="MappingException"/> class with a specified error message.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    public MappingException(string? message)
        : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="MappingException"/> class with a specified error message
    /// and a reference to the inner exception that is the cause of this exception.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    /// <param name="innerException">The exception that is the cause of the current exception.</param>
    public MappingException(string? message, Exception? innerException)
        : base(message, innerException)
    {
    }
}
