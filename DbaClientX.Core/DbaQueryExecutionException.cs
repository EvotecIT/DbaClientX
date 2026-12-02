namespace DBAClientX;

/// <summary>
/// Represents an exception thrown when executing a query fails.
/// </summary>
public class DbaQueryExecutionException : DbaClientXException
{
    /// <summary>The Windows SSPI error for a certificate chain rooted in an untrusted authority.</summary>
    internal const int UntrustedRootHResult = unchecked((int)0x80090325);

    /// <summary>
    /// Gets the query text that was being executed when the exception occurred.
    /// </summary>
    /// <remarks>Query text is no longer retained because exception objects commonly cross logging and PowerShell serialization boundaries.</remarks>
    [Obsolete("Raw query text is not retained. Use QueryFingerprint to correlate a statement without disclosing it.")]
    public string? Query => null;

    /// <summary>Gets a stable SHA-256 fingerprint of the query text, when query text was supplied.</summary>
    public string? QueryFingerprint { get; }

    /// <summary>Gets the full type name of the provider exception that caused the failure, when available.</summary>
    /// <remarks>The original exception is intentionally not retained because provider messages, data, and stack traces can contain command text or parameter values.</remarks>
    public string? ProviderExceptionType { get; }

    /// <summary>Gets the provider error code, when available. Generic <c>E_FAIL</c> HRESULTs are omitted.</summary>
    public int? ProviderErrorCode { get; }

    /// <summary>Gets the provider SQLSTATE when one was supplied as a five-character alphanumeric code.</summary>
    public string? ProviderSqlState { get; }

    /// <summary>Gets a portable, non-sensitive classification of the provider failure.</summary>
    public DbaProviderErrorKind ProviderErrorKind { get; }

    /// <summary>Gets the messages the database server or provider reported for the failure, in the order reported.</summary>
    /// <remarks>
    /// Empty when the provider reported no message or when <see cref="DatabaseClientBase.RedactProviderMessages"/> is set.
    /// Native messages can name objects and include data values from the failing statement.
    /// </remarks>
    public IReadOnlyList<DbaProviderMessage> ProviderMessages { get; } = Array.Empty<DbaProviderMessage>();

    /// <summary>
    /// Initializes a new instance of the <see cref="DbaQueryExecutionException"/> class.
    /// </summary>
    public DbaQueryExecutionException()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="DbaQueryExecutionException"/> class with a message and optional query text.
    /// </summary>
    /// <param name="message">The error message.</param>
    /// <param name="query">The query text that failed, if available.</param>
    public DbaQueryExecutionException(string? message, string? query = null) : base(BuildMessage(message, query))
    {
        QueryFingerprint = CreateFingerprint(query);
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="DbaQueryExecutionException"/> class with a message, query text, and inner exception.
    /// </summary>
    /// <param name="message">The error message.</param>
    /// <param name="query">The query text that failed.</param>
    /// <param name="innerException">The exception that caused the current exception. Only non-sensitive provider metadata is retained.</param>
    public DbaQueryExecutionException(string? message, string? query, Exception? innerException)
        : this(message, query, innerException, null)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="DbaQueryExecutionException"/> class with sanitized provider metadata.
    /// </summary>
    /// <param name="message">The error message.</param>
    /// <param name="query">The query text that failed.</param>
    /// <param name="innerException">The exception that caused the current exception. The original object is not retained.</param>
    /// <param name="providerErrorCode">A provider-native numeric error code, when the caller can supply one safely.</param>
    public DbaQueryExecutionException(
        string? message,
        string? query,
        Exception? innerException,
        int? providerErrorCode)
        : this(message, query, innerException, providerErrorCode, null, DbaProviderErrorKind.Unknown)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="DbaQueryExecutionException"/> class with sanitized provider metadata.
    /// </summary>
    /// <param name="message">The error message.</param>
    /// <param name="query">The query text that failed.</param>
    /// <param name="innerException">The exception that caused the current exception. The original object is not retained.</param>
    /// <param name="providerErrorCode">A provider-native numeric error code, when available.</param>
    /// <param name="providerSqlState">A five-character alphanumeric SQLSTATE, when available.</param>
    /// <param name="providerErrorKind">A portable, non-sensitive provider failure category.</param>
    public DbaQueryExecutionException(
        string? message,
        string? query,
        Exception? innerException,
        int? providerErrorCode,
        string? providerSqlState,
        DbaProviderErrorKind providerErrorKind)
        : this(message, query, innerException, providerErrorCode, providerSqlState, providerErrorKind, null)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="DbaQueryExecutionException"/> class with provider metadata and native messages.
    /// </summary>
    /// <param name="message">The error message.</param>
    /// <param name="query">The query text that failed. Only its fingerprint is retained.</param>
    /// <param name="innerException">The exception that caused the current exception. The original object is not retained.</param>
    /// <param name="providerErrorCode">A provider-native numeric error code, when available.</param>
    /// <param name="providerSqlState">A five-character alphanumeric SQLSTATE, when available.</param>
    /// <param name="providerErrorKind">A portable provider failure category.</param>
    /// <param name="providerMessages">The messages the database server or provider reported, when they should be shown.</param>
    public DbaQueryExecutionException(
        string? message,
        string? query,
        Exception? innerException,
        int? providerErrorCode,
        string? providerSqlState,
        DbaProviderErrorKind providerErrorKind,
        IEnumerable<DbaProviderMessage>? providerMessages) : base(BuildMessage(message, query), CreateSanitizedProviderException(innerException))
    {
        QueryFingerprint = CreateFingerprint(query);
        DbaQueryExecutionException? queryException = innerException as DbaQueryExecutionException;
        ProviderExceptionType = queryException?.ProviderExceptionType ?? innerException?.GetType().FullName;
        ProviderErrorCode = providerErrorCode ?? GetFallbackProviderErrorCode(innerException);
        ProviderSqlState = NormalizeSqlState(providerSqlState ?? queryException?.ProviderSqlState);
        ProviderErrorKind = providerErrorKind == DbaProviderErrorKind.Unknown && queryException != null
            ? queryException.ProviderErrorKind
            : providerErrorKind;
        // Null inherits the wrapped failure's messages; an explicit collection, even an empty one, replaces them.
        ProviderMessages = providerMessages == null
            ? queryException?.ProviderMessages ?? Array.Empty<DbaProviderMessage>()
            : CreateMessageList(providerMessages);
    }

    private DbaQueryExecutionException(DbaQueryExecutionException source, string operationMessage, bool redactProviderMessages)
        : base(operationMessage, CreateSanitizedProviderException(source.InnerException, source.ProviderExceptionType))
    {
        QueryFingerprint = source.QueryFingerprint;
        ProviderExceptionType = source.ProviderExceptionType;
        ProviderErrorCode = source.ProviderErrorCode;
        ProviderSqlState = source.ProviderSqlState;
        ProviderErrorKind = source.ProviderErrorKind;
        ProviderMessages = redactProviderMessages ? Array.Empty<DbaProviderMessage>() : source.ProviderMessages;
    }

    // Error records retain the diagnostic fields, without carrying arbitrary Exception.Data or subclasses.
    internal DbaQueryExecutionException CopyForErrorRecord(bool redactProviderMessages = false)
        => new(this, base.Message, redactProviderMessages);

    private static DbaProviderMessage[] CreateMessageList(IEnumerable<DbaProviderMessage> messages)
        => messages.Where(static message => message != null && message.Message.Length > 0).ToArray();

    /// <summary>Retains existing provider metadata without reporting the generic CLR failure code.</summary>
    internal static int? GetFallbackProviderErrorCode(Exception? exception)
    {
        if (exception is DbaQueryExecutionException queryException) return queryException.ProviderErrorCode;

        const int genericFailure = unchecked((int)0x80004005);
        int? errorCode = (exception as System.Data.Common.DbException)?.ErrorCode;
        return errorCode == genericFailure ? null : errorCode;
    }

    internal (string? Message, string? RecommendedAction) ProviderDiagnosis => ProviderErrorKind switch
    {
        DbaProviderErrorKind.MissingTable => ("The requested table, view, or schema was not found.", null),
        DbaProviderErrorKind.MissingColumn => ("The requested column was not found.", null),
        DbaProviderErrorKind.DuplicateColumn => ("A column with the requested name already exists.", null),
        DbaProviderErrorKind.CertificateValidationFailed when ProviderErrorCode == UntrustedRootHResult =>
            ("The server's TLS certificate could not be validated because its issuing authority is not trusted.",
            "Verify the certificate chain and trust the issuing CA on the client."),
        DbaProviderErrorKind.CertificateValidationFailed =>
            ("The TLS certificate could not be validated.", "Verify its validity, name, and trust chain."),
        DbaProviderErrorKind.TlsHandshakeFailed =>
            ("The TLS handshake failed.", "Check the server certificate name and trust chain, and verify that the client and server support compatible TLS settings."),
        DbaProviderErrorKind.AuthenticationFailed =>
            ("Database login failed.", "Verify the credentials, account status, and authentication settings."),
        DbaProviderErrorKind.DatabaseUnavailable =>
            ("The requested database could not be opened.", "Verify its name, availability, and access permissions."),
        DbaProviderErrorKind.PermissionDenied => ("The database denied permission for the operation.", null),
        DbaProviderErrorKind.Timeout => ("The database operation timed out.", null),
        DbaProviderErrorKind.UndeclaredVariable =>
            ("The SQL Server statement references an undeclared scalar variable.", "Declare the variable in the statement or supply a matching query parameter."),
        DbaProviderErrorKind.TargetPrincipalMismatch =>
            ("The SQL Server target principal name is incorrect.", "Verify that the server name matches the TLS certificate. If using Windows authentication, also verify the SQL Server service principal name (SPN)."),
        DbaProviderErrorKind.SyntaxError =>
            ("The database rejected the SQL syntax.", "Check the statement against the SQL syntax supported by the target database and version."),
        DbaProviderErrorKind.UniqueViolation =>
            ("The operation would create a duplicate key.", "Check for an existing row with the same primary key or unique values."),
        DbaProviderErrorKind.ForeignKeyViolation =>
            ("The operation violated a foreign key constraint.", "Check that the referenced row exists and that no dependent rows block the change."),
        DbaProviderErrorKind.NotNullViolation =>
            ("A required column received a NULL value.", "Supply a value for the required column."),
        DbaProviderErrorKind.ConstraintViolation =>
            ("The operation violated a database constraint.", "Check the table constraints and the values involved in the operation."),
        DbaProviderErrorKind.Deadlock =>
            ("The database detected a deadlock.", "Review the order in which transactions access the same data. Check the transaction state before attempting a safe retry."),
        DbaProviderErrorKind.ConcurrencyConflict =>
            ("Concurrent changes interrupted the database operation.", "Reconnect if the database closed the connection. Check the transaction state before attempting a safe retry."),
        DbaProviderErrorKind.ValueTooLong =>
            ("A value exceeds the destination field's length limit.", "Compare the value length with the destination schema, including whether the limit is measured in bytes or characters."),
        DbaProviderErrorKind.DatabaseBusy =>
            ("Another connection is holding a lock that SQLite needs.", "Check for other writers, long transactions, or ongoing recovery."),
        DbaProviderErrorKind.DatabaseLocked =>
            ("SQLite encountered a lock conflict on the connection or shared cache.", "Finish any active readers or statements that conflict with this operation."),
        DbaProviderErrorKind.ReadOnlyDatabase =>
            ("SQLite could not get the write access it needs for the operation.", "Check the connection's open mode and access to the database and its directory."),
        DbaProviderErrorKind.StorageFull =>
            ("SQLite could not allocate space for the operation.", "Check database size limits and available space for both the database and temporary files."),
        DbaProviderErrorKind.ConnectionLimitReached =>
            ("The database server has no available connections.", "Check server connection limits and whether applications are returning connections to their pools."),
        DbaProviderErrorKind.ConnectionIdentifierUnresolved =>
            ("Oracle Net could not resolve the connection identifier.", "Check the connect identifier and the client's Oracle Net naming configuration."),
        DbaProviderErrorKind.ServiceNotRegistered =>
            ("The Oracle listener does not know the requested service.", "Check the service name and whether the database service has registered with the listener."),
        DbaProviderErrorKind.ListenerUnavailable =>
            ("Oracle could not find a listener at the configured address.", "Check the connection address and whether the listener is running there."),
        DbaProviderErrorKind.StaleSnapshot =>
            ("SQLite could not write because another connection changed the database after this transaction started reading.", "End the transaction and start a fresh one if the work can be safely repeated."),
        _ => default
    };

    /// <summary>Gets the operation message with the provider's own messages, or a portable diagnosis when none were retained.</summary>
    public override string Message
    {
        get
        {
            string message = base.Message;
            var (cause, action) = ProviderDiagnosis;
            if (ProviderMessages.Count > 0) message += " " + string.Join(" ", ProviderMessages.Select(static item => item.Message));
            else if (cause != null) message += " " + cause;
            if (action != null) message += " " + action;
            return AppendProviderDetails(message, includeCategory: cause != null);
        }
    }

    internal string AppendProviderDetails(string message, bool includeCategory)
    {
        var details = new List<string>(3);
        if (ProviderErrorCode is int code) details.Add($"Provider error code: {code.ToString(System.Globalization.CultureInfo.InvariantCulture)}");
        if (ProviderSqlState != null) details.Add($"SQLSTATE: {ProviderSqlState}");
        if (includeCategory) details.Add($"category: {ProviderErrorKind}");
        return details.Count == 0 ? message : $"{message} ({string.Join(", ", details)})";
    }

    private static string? NormalizeSqlState(string? sqlState)
    {
        if (sqlState == null || sqlState.Length != 5 ||
            sqlState.Any(static value => value is not (>= '0' and <= '9' or >= 'A' and <= 'Z' or >= 'a' and <= 'z')))
        {
            return null;
        }

        return sqlState.ToUpperInvariant();
    }

    internal static Exception? CreateSanitizedProviderException(Exception? exception, string? providerExceptionType = null)
    {
        return exception switch
        {
            null => null,
            DbaTransactionException => new DbaTransactionException("The database transaction failed."),
            OperationCanceledException cancellation => new OperationCanceledException(
                "The provider operation was canceled.",
                cancellation.CancellationToken),
            TimeoutException => new TimeoutException("The provider operation timed out."),
            InvalidOperationException => new InvalidOperationException("The provider operation was invalid."),
            ArgumentException => new ArgumentException("The provider rejected an argument."),
            IOException => new IOException("The provider reported an I/O failure."),
            _ => new DbaClientXException(
                $"The provider operation failed with exception type '{providerExceptionType ?? exception.GetType().FullName ?? exception.GetType().Name}'.")
        };
    }

    private static string? BuildMessage(string? message, string? query)
    {
        string? fingerprint = CreateFingerprint(query);
        return fingerprint == null ? message : message + " Statement fingerprint: " + fingerprint + ".";
    }

    internal static string? CreateFingerprint(string? query)
    {
        if (string.IsNullOrWhiteSpace(query)) return null;
        using var sha = System.Security.Cryptography.SHA256.Create();
        byte[] hash = sha.ComputeHash(System.Text.Encoding.UTF8.GetBytes(query));
        return BitConverter.ToString(hash).Replace("-", string.Empty).ToLowerInvariant();
    }
}
