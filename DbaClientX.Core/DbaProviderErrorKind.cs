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
    ConcurrencyConflict = 18,

    /// <summary>A value exceeds the destination field's length limit.</summary>
    ValueTooLong = 19,

    /// <summary>Another connection holds a lock needed by a SQLite operation.</summary>
    DatabaseBusy = 20,

    /// <summary>A SQLite operation conflicts with activity on its connection or shared cache.</summary>
    DatabaseLocked = 21,

    /// <summary>The operation requires write access that the current database connection lacks.</summary>
    ReadOnlyDatabase = 22,

    /// <summary>The database or temporary storage has reached its capacity limit.</summary>
    StorageFull = 23,

    /// <summary>The database server has no available connections.</summary>
    ConnectionLimitReached = 24,

    /// <summary>Oracle Net could not resolve the connection identifier.</summary>
    ConnectionIdentifierUnresolved = 25,

    /// <summary>The listener does not know the requested database service.</summary>
    ServiceNotRegistered = 26,

    /// <summary>The driver could not find a listener at the configured address.</summary>
    ListenerUnavailable = 27,

    /// <summary>Another connection invalidated the SQLite snapshot before a write.</summary>
    StaleSnapshot = 28
}
