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
        DbaProviderErrorKind providerErrorKind) : base(BuildMessage(message, query), CreateSanitizedProviderException(innerException))
    {
        QueryFingerprint = CreateFingerprint(query);
        DbaQueryExecutionException? queryException = innerException as DbaQueryExecutionException;
        ProviderExceptionType = queryException?.ProviderExceptionType ?? innerException?.GetType().FullName;
        ProviderErrorCode = providerErrorCode ?? GetFallbackProviderErrorCode(innerException);
        ProviderSqlState = NormalizeSqlState(providerSqlState ?? queryException?.ProviderSqlState);
        ProviderErrorKind = providerErrorKind == DbaProviderErrorKind.Unknown && queryException != null
            ? queryException.ProviderErrorKind
            : providerErrorKind;
    }

    /// <summary>Retains existing provider metadata without reporting the generic CLR failure code.</summary>
    internal static int? GetFallbackProviderErrorCode(Exception? exception)
    {
        if (exception is DbaQueryExecutionException queryException) return queryException.ProviderErrorCode;

        const int genericFailure = unchecked((int)0x80004005);
        int? errorCode = (exception as System.Data.Common.DbException)?.ErrorCode;
        return errorCode == genericFailure ? null : errorCode;
    }

    /// <summary>Gets the operation message with safe provider diagnostics, when available.</summary>
    public override string Message
    {
        get
        {
            string message = base.Message;
            string? cause = ProviderErrorKind switch
            {
                DbaProviderErrorKind.MissingTable => "The requested table, view, or schema was not found.",
                DbaProviderErrorKind.MissingColumn => "The requested column was not found.",
                DbaProviderErrorKind.DuplicateColumn => "A column with the requested name already exists.",
                DbaProviderErrorKind.CertificateValidationFailed when ProviderErrorCode == UntrustedRootHResult =>
                    "The server's TLS certificate could not be validated because its issuing authority is not trusted. Verify the certificate chain and trust the issuing CA on the client.",
                DbaProviderErrorKind.CertificateValidationFailed =>
                    "The TLS certificate could not be validated. Verify its validity, name, and trust chain.",
                DbaProviderErrorKind.TlsHandshakeFailed => "The TLS handshake failed. Check the server certificate name and trust chain, and verify that the client and server support compatible TLS settings.",
                DbaProviderErrorKind.AuthenticationFailed => "Database login failed. Verify the credentials, account status, and authentication settings.",
                DbaProviderErrorKind.DatabaseUnavailable => "The requested database could not be opened. Verify its name, availability, and access permissions.",
                DbaProviderErrorKind.PermissionDenied => "The database denied permission for the operation.",
                DbaProviderErrorKind.Timeout => "The database operation timed out.",
                _ => null
            };
            if (cause != null) message += " " + cause;

            var details = new List<string>(3);
            if (ProviderErrorCode is int code) details.Add($"Provider error code: {code.ToString(System.Globalization.CultureInfo.InvariantCulture)}");
            if (ProviderSqlState != null) details.Add($"SQLSTATE: {ProviderSqlState}");
            if (cause != null) details.Add($"category: {ProviderErrorKind}");
            return details.Count == 0 ? message : $"{message} ({string.Join(", ", details)})";
        }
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

    internal static Exception? CreateSanitizedProviderException(Exception? exception)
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
                $"The provider operation failed with exception type '{exception.GetType().FullName ?? exception.GetType().Name}'.")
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
