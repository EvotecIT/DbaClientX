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
    TlsHandshakeFailed = 9,

    /// <summary>The statement references a scalar variable that was not declared or bound.</summary>
    UndeclaredVariable = 10,

    /// <summary>The server identity did not match the TLS or Windows authentication target name.</summary>
    TargetPrincipalMismatch = 11,

    /// <summary>The database rejected the statement's SQL syntax.</summary>
    SyntaxError = 12,

    /// <summary>The operation violated a unique or primary key constraint.</summary>
    UniqueViolation = 13,

    /// <summary>The operation violated a foreign key constraint.</summary>
    ForeignKeyViolation = 14,

    /// <summary>The operation attempted to store NULL in a column that requires a value.</summary>
    NotNullViolation = 15,

    /// <summary>The operation violated a database constraint.</summary>
    ConstraintViolation = 16,

    /// <summary>The database detected a deadlock.</summary>
    Deadlock = 17,

    /// <summary>Concurrent changes interrupted the database operation.</summary>
    ConcurrencyConflict = 18
}
