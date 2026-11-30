namespace DBAClientX;

/// <summary>Identifies a non-sensitive provider failure category that callers can safely inspect.</summary>
public enum DbaProviderErrorKind
{
    /// <summary>The provider failure has no portable classification.</summary>
    Unknown = 0,

    /// <summary>The requested table, view, or schema does not exist.</summary>
    MissingTable = 1,

    /// <summary>The requested column does not exist.</summary>
    MissingColumn = 2,

    /// <summary>A column with the requested name already exists.</summary>
    DuplicateColumn = 3,

    /// <summary>The provider could not validate the server's TLS certificate.</summary>
    CertificateValidationFailed = 4,

    /// <summary>The provider rejected the login.</summary>
    AuthenticationFailed = 5,

    /// <summary>The provider could not open the requested database.</summary>
    DatabaseUnavailable = 6,

    /// <summary>The provider denied permission to perform the operation.</summary>
    PermissionDenied = 7,

    /// <summary>The provider's deadline for the operation expired.</summary>
    Timeout = 8,

    /// <summary>The provider could not negotiate a TLS connection.</summary>
    TlsHandshakeFailed = 9
}
