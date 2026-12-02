namespace DBAClientX;

/// <summary>Carries an informational message the database server sent while a command ran.</summary>
public sealed class DbaProviderMessageEventArgs : EventArgs
{
    /// <summary>Initializes a new instance of the <see cref="DbaProviderMessageEventArgs"/> class.</summary>
    /// <param name="message">The message the server sent.</param>
    public DbaProviderMessageEventArgs(DbaProviderMessage message)
        => Message = message ?? throw new ArgumentNullException(nameof(message));

    /// <summary>Gets the message the server sent.</summary>
    public DbaProviderMessage Message { get; }
}

public abstract partial class DatabaseClientBase
{
    private volatile bool _redactProviderMessages;

    /// <summary>
    /// Gets or sets whether exceptions leave out the messages reported by the database server.
    /// </summary>
    /// <remarks>
    /// By default a <see cref="DbaQueryExecutionException"/> carries the server's own messages, such as
    /// <c>Must declare the scalar variable "@x".</c>, in <see cref="DbaQueryExecutionException.ProviderMessages"/>
    /// and in its <see cref="Exception.Message"/>. Those messages can name objects and include data values from the
    /// failing statement, for example a duplicate key. Set this when exceptions are written to logs or other places
    /// that must not hold that data; the error code, SQLSTATE and portable classification are kept either way.
    /// </remarks>
    public bool RedactProviderMessages
    {
        get => _redactProviderMessages;
        set => _redactProviderMessages = value;
    }

    /// <summary>
    /// Occurs when the database server sends an informational message while a command runs, such as the output of
    /// SQL Server's <c>PRINT</c> or a low-severity <c>RAISERROR</c>.
    /// </summary>
    /// <remarks>Handlers run on the thread that reads the server response and should return quickly.</remarks>
    public event EventHandler<DbaProviderMessageEventArgs>? ProviderMessageReceived;

    /// <summary>Raises <see cref="ProviderMessageReceived"/>.</summary>
    /// <param name="message">The message the server sent.</param>
    protected void OnProviderMessageReceived(DbaProviderMessage message)
        => ProviderMessageReceived?.Invoke(this, new DbaProviderMessageEventArgs(message));
}
