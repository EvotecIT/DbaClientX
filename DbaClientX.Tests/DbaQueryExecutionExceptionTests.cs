using DBAClientX;
using DBAClientX.DataMovement;
using Microsoft.Data.Sqlite;
using MySqlConnector;
using Npgsql;

namespace DbaClientX.Tests;

public sealed class DbaQueryExecutionExceptionTests
{
    [Fact]
    public void QueryText_IsNotExposedByMessageOrProperties()
    {
        const string query = "SELECT * FROM Users WHERE Password = 'super-secret'";

        var exception = new DbaQueryExecutionException("Failed to execute query.", query);

        Assert.DoesNotContain("super-secret", exception.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(query, exception.ToString(), StringComparison.Ordinal);
        Assert.NotNull(exception.QueryFingerprint);
        Assert.Equal(64, exception.QueryFingerprint!.Length);
    }

    [Fact]
    public void EquivalentQueries_HaveTheSameFingerprint()
    {
        var first = new DbaQueryExecutionException("First", "SELECT 1");
        var second = new DbaQueryExecutionException("Second", "SELECT 1");

        Assert.Equal(first.QueryFingerprint, second.QueryFingerprint);
    }

    [Fact]
    public void ProviderException_IsReducedToNonSensitiveMetadata()
    {
        const string secret = "provider-secret-value";
        var providerException = new InvalidOperationException(secret);
        providerException.Data["command"] = "SELECT secret FROM credentials";

        var exception = new DbaQueryExecutionException(
            "Failed to execute query.",
            "SELECT * FROM credentials WHERE password = 'query-secret'",
            providerException);

        Assert.IsType<InvalidOperationException>(exception.InnerException);
        Assert.NotSame(providerException, exception.InnerException);
        Assert.Equal(typeof(InvalidOperationException).FullName, exception.ProviderExceptionType);
        Assert.Null(exception.ProviderErrorCode);
        Assert.Null(exception.ProviderSqlState);
        Assert.Equal(DbaProviderErrorKind.Unknown, exception.ProviderErrorKind);
        Assert.DoesNotContain(secret, exception.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain("SELECT secret", exception.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain("query-secret", exception.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public void ProviderClassification_IsRetainedWithoutProviderExceptionDetails()
    {
        const string secret = "native-provider-secret";

        var exception = new DbaQueryExecutionException(
            "Failed to execute query.",
            "SELECT * FROM MissingRows",
            new InvalidOperationException(secret),
            providerErrorCode: 208,
            providerSqlState: "42P01",
            providerErrorKind: DbaProviderErrorKind.MissingTable);

        Assert.Equal(208, exception.ProviderErrorCode);
        Assert.Equal("42P01", exception.ProviderSqlState);
        Assert.Equal(DbaProviderErrorKind.MissingTable, exception.ProviderErrorKind);
        string rendered = exception.ToString();
        Assert.Contains("Provider error code: 208", rendered, StringComparison.Ordinal);
        Assert.Contains("SQLSTATE: 42P01", rendered, StringComparison.Ordinal);
        Assert.Contains("category: MissingTable", rendered, StringComparison.Ordinal);
        Assert.DoesNotContain(secret, rendered, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(-2)]
    [InlineData(1205)]
    public void Message_RendersNativeErrorCodeWithoutProviderDetails(int errorCode)
    {
        const string secret = "provider-and-query-secret";
        var native = new InvalidOperationException(secret);
        native.Data["parameter"] = secret;
        var exception = new DbaQueryExecutionException(
            "Database operation failed.",
            $"SELECT '{secret}'",
            native,
            providerErrorCode: errorCode);

        string rendered = exception.Message;

        Assert.Contains($"Provider error code: {errorCode}", rendered, StringComparison.Ordinal);
        Assert.DoesNotContain(secret, rendered, StringComparison.Ordinal);
        Assert.Contains(exception.QueryFingerprint!, rendered, StringComparison.Ordinal);
        Assert.StartsWith("Database operation failed. Statement fingerprint: " + exception.QueryFingerprint + ".", rendered, StringComparison.Ordinal);
    }

    [Fact]
    public void LegacyConstructor_PreservesNestedSanitizedProviderMetadata()
    {
        var original = new DbaQueryExecutionException(
            "First failure.",
            "SELECT first",
            new InvalidOperationException("provider-secret"),
            providerErrorCode: 1146,
            providerSqlState: "42S02",
            providerErrorKind: DbaProviderErrorKind.MissingTable);

        var wrapped = new DbaQueryExecutionException("Second failure.", "SELECT second", original);

        Assert.Equal(1146, wrapped.ProviderErrorCode);
        Assert.Equal("42S02", wrapped.ProviderSqlState);
        Assert.Equal(DbaProviderErrorKind.MissingTable, wrapped.ProviderErrorKind);
        Assert.Equal(typeof(InvalidOperationException).FullName, wrapped.ProviderExceptionType);
    }

    [Fact]
    public void ProviderFactory_ExtractsPostgreSqlStateAndClassification()
    {
        using var provider = new PostgreSqlExceptionFactory();
        var native = new PostgresException(
            "provider-secret",
            "ERROR",
            "ERROR",
            PostgresErrorCodes.UndefinedTable);

        DbaQueryExecutionException exception = provider.Wrap(native);

        Assert.Equal(PostgresErrorCodes.UndefinedTable, exception.ProviderSqlState);
        Assert.Null(exception.ProviderErrorCode);
        Assert.Equal(DbaProviderErrorKind.MissingTable, exception.ProviderErrorKind);
        Assert.Equal(typeof(PostgresException).FullName, exception.ProviderExceptionType);
        Assert.Contains($"SQLSTATE: {PostgresErrorCodes.UndefinedTable}", exception.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("Provider error code", exception.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("provider-secret", exception.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public void PostgreSqlTimeout_ReportsCauseWithoutNativeExceptionText()
    {
        const string secret = "native-timeout-diagnostic";
        using var provider = new PostgreSqlExceptionFactory();
        var exception = provider.Wrap(new NpgsqlException(secret, new TimeoutException(secret)));

        Assert.Equal(DbaProviderErrorKind.Timeout, exception.ProviderErrorKind);
        Assert.Contains("The database operation timed out", exception.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(secret, exception.ToString(), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(PostgresErrorCodes.InvalidPassword, "invalid password for private-login", null, DbaProviderErrorKind.AuthenticationFailed, "Database login failed")]
    [InlineData(PostgresErrorCodes.InvalidAuthorizationSpecification, "authentication rule rejected private-login", null, DbaProviderErrorKind.AuthenticationFailed, "Database login failed")]
    [InlineData(PostgresErrorCodes.SyntaxError, "private SQL text", null, DbaProviderErrorKind.SyntaxError, "The database rejected the SQL syntax.")]
    [InlineData(PostgresErrorCodes.StringDataRightTruncation, "private value", null, DbaProviderErrorKind.ValueTooLong, "exceeds the destination field's length limit")]
    [InlineData(PostgresErrorCodes.InvalidCatalogName, "private database name", null, DbaProviderErrorKind.DatabaseUnavailable, "The requested database could not be opened.")]
    [InlineData(PostgresErrorCodes.TooManyConnections, "private connection context", null, DbaProviderErrorKind.ConnectionLimitReached, "The database server has no available connections.")]
    [InlineData(PostgresErrorCodes.UndefinedColumn, "private column name", null, DbaProviderErrorKind.MissingColumn, "The requested column was not found.")]
    [InlineData(PostgresErrorCodes.InsufficientPrivilege, "private role name", null, DbaProviderErrorKind.PermissionDenied, "The database denied permission")]
    [InlineData(PostgresErrorCodes.UniqueViolation, "private key", null, DbaProviderErrorKind.UniqueViolation, "The operation would create a duplicate key.")]
    [InlineData(PostgresErrorCodes.ForeignKeyViolation, "private key", null, DbaProviderErrorKind.ForeignKeyViolation, "The operation violated a foreign key constraint.")]
    [InlineData(PostgresErrorCodes.NotNullViolation, "private column", null, DbaProviderErrorKind.NotNullViolation, "A required column received a NULL value.")]
    [InlineData(PostgresErrorCodes.CheckViolation, "private constraint name", null, DbaProviderErrorKind.ConstraintViolation, "The operation violated a database constraint.")]
    [InlineData(PostgresErrorCodes.DeadlockDetected, "private lock details", null, DbaProviderErrorKind.Deadlock, "The database detected a deadlock.")]
    [InlineData(PostgresErrorCodes.SerializationFailure, "private lock details", null, DbaProviderErrorKind.ConcurrencyConflict, "Concurrent changes interrupted the database operation.")]
    [InlineData(PostgresErrorCodes.SerializationFailure, "canceling statement due to conflict with recovery", "ProcessInterrupts", DbaProviderErrorKind.ConcurrencyConflict, "Concurrent changes interrupted the database operation.")]
    [InlineData(PostgresErrorCodes.SerializationFailure, "terminating connection due to conflict with recovery", "ProcessRecoveryConflictInterrupt", DbaProviderErrorKind.ConcurrencyConflict, "Reconnect if the database closed the connection.")]
    [InlineData(PostgresErrorCodes.QueryCanceled, "canceling statement due to statement timeout", "ProcessInterrupts", DbaProviderErrorKind.Timeout, "The database operation timed out")]
    [InlineData(PostgresErrorCodes.LockNotAvailable, "canceling statement due to lock timeout", "ProcessInterrupts", DbaProviderErrorKind.Timeout, "The database operation timed out")]
    [InlineData(PostgresErrorCodes.QueryCanceled, "canceling statement due to statement timeout", "exec_stmt_raise", DbaProviderErrorKind.Unknown, "SQLSTATE: 57014")]
    [InlineData(PostgresErrorCodes.QueryCanceled, "canceling statement due to user request", "ProcessInterrupts", DbaProviderErrorKind.Unknown, "SQLSTATE: 57014")]
    [InlineData(PostgresErrorCodes.LockNotAvailable, "could not obtain lock", null, DbaProviderErrorKind.Unknown, "SQLSTATE: 55P03")]
    public void PostgreSqlServerError_ReportsSafeDiagnosis(string state, string message, string? routine, DbaProviderErrorKind kind, string expected)
    {
        using var provider = new PostgreSqlExceptionFactory();
        var native = new PostgresException(message, "ERROR", "ERROR", state, detail: "private-provider-detail", routine: routine);

        var exception = provider.Wrap(native);

        Assert.Equal(kind, exception.ProviderErrorKind);
        Assert.Equal(state, exception.ProviderSqlState);
        Assert.Contains(expected, exception.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(message, exception.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain("private-provider-detail", exception.ToString(), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("Exception while performing SSL handshake", DbaProviderErrorKind.TlsHandshakeFailed, "The TLS handshake failed")]
    [InlineData("SSL connection requested. No SSL enabled connection from this host is configured.", DbaProviderErrorKind.TlsHandshakeFailed, "The TLS handshake failed")]
    [InlineData("Exception while authenticating", DbaProviderErrorKind.Unknown, "Failed to execute stored procedure.")]
    public void NpgsqlAuthenticationFailure_UsesTheTlsSpecificDriverContext(string context, DbaProviderErrorKind kind, string expected)
    {
        using var provider = new PostgreSqlExceptionFactory();
        var native = new NpgsqlException(context, new System.Security.Authentication.AuthenticationException("private-endpoint"));

        var exception = provider.Wrap(native);

        Assert.Equal(kind, exception.ProviderErrorKind);
        Assert.Contains(expected, exception.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("private-endpoint", exception.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public void NpgsqlWrappedHandshakeCancellation_StaysUnclassified()
    {
        using var provider = new PostgreSqlExceptionFactory();
        var native = new NpgsqlException("Exception while performing SSL handshake", new OperationCanceledException());

        Assert.Equal(DbaProviderErrorKind.Unknown, provider.Wrap(native).ProviderErrorKind);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void NpgsqlMixedHostFailures_StayUnclassifiedRegardlessOfHostOrder(bool reverse)
    {
        using var provider = new PostgreSqlExceptionFactory();
        Exception[] hostFailures =
        {
            new PostgresException("private-login-detail", "ERROR", "ERROR", PostgresErrorCodes.InvalidPassword),
            new NpgsqlException("Exception while performing SSL handshake", new System.Security.Authentication.AuthenticationException("private-tls-detail"))
        };
        if (reverse) Array.Reverse(hostFailures);
        var native = new NpgsqlException("Failed to connect to a suitable host.", new AggregateException(hostFailures));

        var exception = provider.Wrap(native);

        Assert.Equal(DbaProviderErrorKind.Unknown, exception.ProviderErrorKind);
        Assert.Null(exception.ProviderSqlState);
        Assert.DoesNotContain("private-login-detail", exception.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain("private-tls-detail", exception.ToString(), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(MySqlErrorCode.AccessDenied, "Login for private-user rejected.", DbaProviderErrorKind.AuthenticationFailed, "Database login failed")]
    [InlineData(MySqlErrorCode.ParseError, "private SQL text", DbaProviderErrorKind.SyntaxError, "The database rejected the SQL syntax.")]
    [InlineData(MySqlErrorCode.DataTooLong, "private value", DbaProviderErrorKind.ValueTooLong, "exceeds the destination field's length limit")]
    [InlineData(MySqlErrorCode.UnknownDatabase, "private database name", DbaProviderErrorKind.DatabaseUnavailable, "The requested database could not be opened.")]
    [InlineData(MySqlErrorCode.ConnectionCountError, "private connection context", DbaProviderErrorKind.ConnectionLimitReached, "The database server has no available connections.")]
    [InlineData(MySqlErrorCode.BadFieldError, "private column name", DbaProviderErrorKind.MissingColumn, "The requested column was not found.")]
    [InlineData(MySqlErrorCode.TableAccessDenied, "private table name", DbaProviderErrorKind.PermissionDenied, "The database denied permission")]
    [InlineData(MySqlErrorCode.DuplicateKeyEntry, "private key", DbaProviderErrorKind.UniqueViolation, "The operation would create a duplicate key.")]
    [InlineData(MySqlErrorCode.NoReferencedRow2, "private key", DbaProviderErrorKind.ForeignKeyViolation, "The operation violated a foreign key constraint.")]
    [InlineData(MySqlErrorCode.ColumnCannotBeNull, "private column", DbaProviderErrorKind.NotNullViolation, "A required column received a NULL value.")]
    [InlineData((MySqlErrorCode)3819, "private constraint name", DbaProviderErrorKind.ConstraintViolation, "The operation violated a database constraint.")]
    [InlineData(MySqlErrorCode.LockDeadlock, "private lock details", DbaProviderErrorKind.Deadlock, "The database detected a deadlock.")]
    [InlineData(MySqlErrorCode.CommandTimeoutExpired, "private command data", DbaProviderErrorKind.Timeout, "The database operation timed out")]
    [InlineData(MySqlErrorCode.QueryTimeout, "private server-side command data", DbaProviderErrorKind.Timeout, "The database operation timed out")]
    [InlineData(MySqlErrorCode.UnableToConnectToHost, "Connect Timeout expired.", DbaProviderErrorKind.Timeout, "The database operation timed out")]
    [InlineData(MySqlErrorCode.UnableToConnectToHost, "Connect Timeout expired. All pooled connections are in use.", DbaProviderErrorKind.Timeout, "The database operation timed out")]
    [InlineData(MySqlErrorCode.UnableToConnectToHost, "SSL Authentication Error", DbaProviderErrorKind.TlsHandshakeFailed, "The TLS handshake failed")]
    [InlineData(MySqlErrorCode.UnableToConnectToHost, "MySQL Server rejected client certificate", DbaProviderErrorKind.TlsHandshakeFailed, "The TLS handshake failed")]
    [InlineData(MySqlErrorCode.UnableToConnectToHost, "Unable to connect to any of the specified MySQL hosts.", DbaProviderErrorKind.Unknown, "Provider error code: 1042")]
    [InlineData(MySqlErrorCode.QueryInterrupted, "Query execution was interrupted", DbaProviderErrorKind.Unknown, "Provider error code: 1317")]
    public void MySqlError_ReportsSafeDiagnosis(MySqlErrorCode code, string message, DbaProviderErrorKind kind, string expected)
    {
        using var provider = new MySqlExceptionFactory();
        var native = ProviderRetryTests.CreateMySqlException(code, message: message);
        native.Data["payload"] = "private-provider-detail";

        var exception = provider.Wrap(native);

        Assert.Equal(kind, exception.ProviderErrorKind);
        Assert.Equal((int)code, exception.ProviderErrorCode);
        Assert.Contains(expected, exception.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(message, exception.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain("private-provider-detail", exception.ToString(), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("SSL Authentication Error")]
    [InlineData("Connect Timeout expired.")]
    public void MySqlServerError_DoesNotUseConnectorOnlyMessages(string message)
    {
        using var provider = new MySqlExceptionFactory();
        var native = ProviderRetryTests.CreateMySqlException(MySqlErrorCode.UnableToConnectToHost, message: message, sqlState: "45000");

        var exception = provider.Wrap(native);

        Assert.Equal(DbaProviderErrorKind.Unknown, exception.ProviderErrorKind);
        Assert.Equal("45000", exception.ProviderSqlState);
        Assert.Equal(1042, exception.ProviderErrorCode);
        Assert.DoesNotContain(message, exception.ToString(), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(1017, DbaProviderErrorKind.AuthenticationFailed, "Database login failed")]
    [InlineData(12154, DbaProviderErrorKind.ConnectionIdentifierUnresolved, "Oracle Net could not resolve the connection identifier.")]
    [InlineData(12514, DbaProviderErrorKind.ServiceNotRegistered, "The Oracle listener does not know the requested service.")]
    [InlineData(12541, DbaProviderErrorKind.ListenerUnavailable, "Oracle could not find a listener at the configured address.")]
    [InlineData(12899, DbaProviderErrorKind.ValueTooLong, "exceeds the destination field's length limit")]
    [InlineData(933, DbaProviderErrorKind.SyntaxError, "The database rejected the SQL syntax.")]
    [InlineData(900, DbaProviderErrorKind.Unknown, "Provider error code: 900")]
    [InlineData(1031, DbaProviderErrorKind.PermissionDenied, "The database denied permission")]
    [InlineData(1, DbaProviderErrorKind.UniqueViolation, "The operation would create a duplicate key.")]
    [InlineData(2291, DbaProviderErrorKind.ForeignKeyViolation, "The operation violated a foreign key constraint.")]
    [InlineData(1400, DbaProviderErrorKind.NotNullViolation, "A required column received a NULL value.")]
    [InlineData(2290, DbaProviderErrorKind.ConstraintViolation, "The operation violated a database constraint.")]
    [InlineData(60, DbaProviderErrorKind.Deadlock, "The database detected a deadlock.")]
    [InlineData(8177, DbaProviderErrorKind.ConcurrencyConflict, "Concurrent changes interrupted the database operation.")]
    [InlineData(28000, DbaProviderErrorKind.AuthenticationFailed, "Database login failed")]
    [InlineData(28001, DbaProviderErrorKind.AuthenticationFailed, "Database login failed")]
    [InlineData(29024, DbaProviderErrorKind.CertificateValidationFailed, "The TLS certificate could not be validated")]
    [InlineData(28860, DbaProviderErrorKind.TlsHandshakeFailed, "The TLS handshake failed")]
    [InlineData(12170, DbaProviderErrorKind.Timeout, "The database operation timed out")]
    [InlineData(12535, DbaProviderErrorKind.Timeout, "The database operation timed out")]
    [InlineData(50000, DbaProviderErrorKind.Timeout, "The database operation timed out")]
    [InlineData(50012, DbaProviderErrorKind.Timeout, "The database operation timed out")]
    [InlineData(1013, DbaProviderErrorKind.Unknown, "Provider error code: 1013")]
    public void OracleError_ReportsSafeDiagnosis(int number, DbaProviderErrorKind kind, string expected)
    {
        using var provider = new OracleExceptionFactory();
        var native = ProviderRetryTests.CreateOracleException(number, "private-oracle-detail");

        var exception = provider.Wrap(native);

        Assert.Equal(kind, exception.ProviderErrorKind);
        Assert.Equal(number, exception.ProviderErrorCode);
        Assert.Contains(expected, exception.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("private-oracle-detail", exception.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain("issuing authority is not trusted", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void SqliteMissingTable_RetainsPortableClassificationEndToEnd()
    {
        string path = Path.Combine(Path.GetTempPath(), $"dbaclientx-{Guid.NewGuid():N}.db");
        try
        {
            using var sqlite = new SQLite();
            var exception = Assert.Throws<DbaQueryExecutionException>(() =>
                sqlite.Query(path, "SELECT * FROM MissingRows"));

            Assert.Equal(DbaProviderErrorKind.MissingTable, exception.ProviderErrorKind);
            Assert.Equal(1, exception.ProviderErrorCode);
            var adapter = new SQLiteTableCopyAdapter($"Data Source={path}");
            Assert.True(((IDbaTableCopyMissingTableClassifier)adapter).IsMissingTableException(exception));
        }
        finally
        {
            if (File.Exists(path))
            {
                File.Delete(path);
            }
        }
    }

    [Theory]
    [InlineData("CREATE INDEX IX_Missing ON Rows (provider_sensitive_column)", DbaProviderErrorKind.MissingColumn, false)]
    [InlineData("CREATE INDEX IX_Missing ON Rows (provider_sensitive_column)", DbaProviderErrorKind.MissingColumn, true)]
    [InlineData("INSERT INTO Rows (provider_sensitive_column) VALUES (1)", DbaProviderErrorKind.MissingColumn, true)]
    [InlineData("ALTER TABLE Rows ADD COLUMN provider_sensitive_column INTEGER", DbaProviderErrorKind.DuplicateColumn, false)]
    [InlineData("ALTER TABLE Rows ADD COLUMN provider_sensitive_column INTEGER", DbaProviderErrorKind.DuplicateColumn, true)]
    [InlineData("SELEC provider_sensitive_column FROM Rows", DbaProviderErrorKind.Unknown, true)]
    public async Task SqliteSchemaFailures_RetainClassificationWithoutColumnNames(
        string query, DbaProviderErrorKind expectedKind, bool asynchronous)
    {
        string path = Path.Combine(Path.GetTempPath(), $"dbaclientx-{Guid.NewGuid():N}.db");
        try
        {
            using var sqlite = new SQLite { RedactProviderMessages = true };
            string schema = expectedKind == DbaProviderErrorKind.DuplicateColumn
                ? "CREATE TABLE Rows (provider_sensitive_column INTEGER)"
                : "CREATE TABLE Rows (Id INTEGER)";
            sqlite.ExecuteNonQuery(path, schema);

            DbaQueryExecutionException exception = asynchronous
                ? await Assert.ThrowsAsync<DbaQueryExecutionException>(() => sqlite.ExecuteNonQueryAsync(path, query))
                : Assert.Throws<DbaQueryExecutionException>(() => sqlite.ExecuteNonQuery(path, query));

            Assert.Equal(expectedKind, exception.ProviderErrorKind);
            Assert.Equal(1, exception.ProviderErrorCode);
            Assert.DoesNotContain("provider_sensitive_column", exception.ToString(), StringComparison.Ordinal);
            var adapter = new SQLiteTableCopyAdapter($"Data Source={path}");
            Assert.False(((IDbaTableCopyMissingTableClassifier)adapter).IsMissingTableException(exception));
        }
        finally
        {
            if (File.Exists(path)) File.Delete(path);
        }
    }

    [Theory]
    [InlineData("INSERT INTO PrivateRows VALUES (1, 'another', NULL)", DbaProviderErrorKind.UniqueViolation, "duplicate key")]
    [InlineData("INSERT INTO PrivateRows VALUES (2, NULL, NULL)", DbaProviderErrorKind.NotNullViolation, "required column received a NULL value")]
    [InlineData("PRAGMA foreign_keys=ON; INSERT INTO PrivateRows VALUES (2, 'another', 1)", DbaProviderErrorKind.ForeignKeyViolation, "foreign key constraint")]
    [InlineData("INSERT INTO PrivateRows VALUES (2, 'private-value', NULL)", DbaProviderErrorKind.ConstraintViolation, "violated a database constraint")]
    public void SqliteConstraintFailures_UseExtendedCodeWithoutDisclosingData(string query, DbaProviderErrorKind kind, string diagnosis)
    {
        string path = Path.Combine(Path.GetTempPath(), $"dbaclientx-{Guid.NewGuid():N}.db");
        try
        {
            using var sqlite = new SQLite { RedactProviderMessages = true };
            sqlite.ExecuteNonQuery(path, """
                CREATE TABLE Parent (Id INTEGER PRIMARY KEY);
                CREATE TABLE PrivateRows (Id INTEGER PRIMARY KEY, Value TEXT NOT NULL CHECK (Value != 'private-value'), ParentId INTEGER REFERENCES Parent(Id));
                INSERT INTO PrivateRows VALUES (1, 'first', NULL);
                """);

            var failure = Assert.Throws<DbaQueryExecutionException>(() => sqlite.ExecuteNonQuery(path, query));

            Assert.Equal(19, failure.ProviderErrorCode);
            Assert.Equal(kind, failure.ProviderErrorKind);
            Assert.Contains(diagnosis, failure.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("PrivateRows", failure.ToString(), StringComparison.Ordinal);
            Assert.DoesNotContain("private-value", failure.ToString(), StringComparison.Ordinal);
        }
        finally
        {
            if (File.Exists(path)) File.Delete(path);
        }
    }

    [Theory]
    [InlineData(5, 5, DbaProviderErrorKind.DatabaseBusy, "Another connection is holding a lock")]
    [InlineData(5, 517, DbaProviderErrorKind.StaleSnapshot, "start a fresh one")]
    [InlineData(6, 262, DbaProviderErrorKind.DatabaseLocked, "lock conflict on the connection or shared cache")]
    [InlineData(8, 8, DbaProviderErrorKind.ReadOnlyDatabase, "Check the connection's open mode")]
    [InlineData(13, 13, DbaProviderErrorKind.StorageFull, "available space")]
    public void SqliteOperationalErrors_UseSpecificSafeDiagnoses(int code, int extendedCode, DbaProviderErrorKind kind, string diagnosis)
    {
        using var provider = new SqliteExceptionFactory();
        var exception = provider.Wrap(new SqliteException("private SQLite file path", code, extendedCode));

        Assert.Equal(kind, exception.ProviderErrorKind);
        Assert.Equal(code, exception.ProviderErrorCode);
        Assert.Contains(diagnosis, exception.Message);
        Assert.DoesNotContain("private SQLite file path", exception.ToString());
    }

    [Fact]
    public void SqliteSchemaFailure_ShowsServerMessageByDefault()
    {
        string path = Path.Combine(Path.GetTempPath(), $"dbaclientx-{Guid.NewGuid():N}.db");
        try
        {
            using var sqlite = new SQLite();
            sqlite.ExecuteNonQuery(path, "CREATE TABLE Rows (Id INTEGER)");

            var exception = Assert.Throws<DbaQueryExecutionException>(() => sqlite.ExecuteNonQuery(path, "SELECT missing_column FROM Rows"));

            DbaProviderMessage message = Assert.Single(exception.ProviderMessages);
            Assert.Equal(1, message.Number);
            Assert.Contains("no such column: missing_column", message.Message, StringComparison.Ordinal);
            Assert.Contains("no such column: missing_column", exception.Message, StringComparison.Ordinal);
            Assert.Contains("category: MissingColumn", exception.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("The requested column was not found.", exception.Message, StringComparison.Ordinal);
        }
        finally
        {
            if (File.Exists(path)) File.Delete(path);
        }
    }

    [Fact]
    public void PostgreSqlServerError_KeepsMessageDetailHintAndPosition()
    {
        using var provider = new PostgreSqlExceptionFactory(redactProviderMessages: false);
        var native = new PostgresException(
            "column \"nme\" does not exist",
            "ERROR",
            "ERROR",
            PostgresErrorCodes.UndefinedColumn,
            detail: "The table has no such column.",
            hint: "Perhaps you meant to reference the column \"name\".",
            position: 8);

        var exception = provider.Wrap(native);

        DbaProviderMessage message = Assert.Single(exception.ProviderMessages);
        Assert.Equal("ERROR", message.Severity);
        Assert.Equal(PostgresErrorCodes.UndefinedColumn, message.SqlState);
        Assert.Equal(8, message.Position);
        Assert.Equal(
            string.Join(Environment.NewLine,
                "ERROR 42703",
                "column \"nme\" does not exist",
                "DETAIL: The table has no such column.",
                "HINT: Perhaps you meant to reference the column \"name\".",
                "POSITION: 8"),
            message.ToString());
        Assert.Contains("column \"nme\" does not exist", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void MySqlServerError_UsesMySqlClientHeading()
    {
        using var provider = new MySqlExceptionFactory(redactProviderMessages: false);
        var native = ProviderRetryTests.CreateMySqlException(MySqlErrorCode.BadFieldError, message: "Unknown column 'nme' in 'field list'", sqlState: "42S22");

        var exception = provider.Wrap(native);

        DbaProviderMessage message = Assert.Single(exception.ProviderMessages);
        Assert.Equal((int)MySqlErrorCode.BadFieldError, message.Number);
        Assert.Equal("ERROR 1054 (42S22)" + Environment.NewLine + "Unknown column 'nme' in 'field list'", message.ToString());
        Assert.Contains("Unknown column 'nme' in 'field list'", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void OracleError_KeepsOraMessageWithoutSeparateHeading()
    {
        using var provider = new OracleExceptionFactory(redactProviderMessages: false);
        var ctor = typeof(Oracle.ManagedDataAccess.Client.OracleException).GetConstructor(System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance,
            null, new[] { typeof(int), typeof(string), typeof(string), typeof(string), typeof(int) }, null)!;
        var native = (Oracle.ManagedDataAccess.Client.OracleException)ctor.Invoke(new object?[] { 942, string.Empty, string.Empty, "ORA-00942: table or view does not exist", 0 });

        var exception = provider.Wrap(native);

        DbaProviderMessage message = Assert.Single(exception.ProviderMessages);
        Assert.Null(message.Header);
        Assert.Equal(942, message.Number);
        Assert.StartsWith("ORA-00942: table or view does not exist", message.Message, StringComparison.Ordinal);
        Assert.Contains("ORA-00942: table or view does not exist", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ExplicitEmptyMessages_DoNotInheritWrappedServerMessages()
    {
        var inner = new DbaQueryExecutionException(
            "Failed to execute query.",
            null,
            null,
            2627,
            null,
            DbaProviderErrorKind.UniqueViolation,
            new[] { new DbaProviderMessage("The duplicate key value is (private-key).") });

        var inherited = new DbaQueryExecutionException("Outer.", null, inner, null, null, DbaProviderErrorKind.Unknown, null);
        var redacted = new DbaQueryExecutionException("Outer.", null, inner, null, null, DbaProviderErrorKind.Unknown, Array.Empty<DbaProviderMessage>());

        Assert.Single(inherited.ProviderMessages);
        Assert.Empty(redacted.ProviderMessages);
        Assert.DoesNotContain("private-key", redacted.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public void RedactedClient_DropsMessagesOfWrappedFailures()
    {
        using var provider = new SqliteExceptionFactory(redactProviderMessages: true);
        var inner = new DbaQueryExecutionException(
            "Failed to execute query.", null, null, 19, null, DbaProviderErrorKind.UniqueViolation,
            new[] { new DbaProviderMessage("UNIQUE constraint failed: private_table.private_column") });

        var exception = provider.Wrap(inner);

        Assert.Empty(exception.ProviderMessages);
        Assert.DoesNotContain("private_column", exception.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public void RedactedClient_KeepsCodesButDropsServerMessages()
    {
        using var provider = new MySqlExceptionFactory(redactProviderMessages: true);
        var native = ProviderRetryTests.CreateMySqlException(MySqlErrorCode.DuplicateKeyEntry, message: "Duplicate entry 'private-key' for key 'PRIMARY'", sqlState: "23000");

        var exception = provider.Wrap(native);

        Assert.Empty(exception.ProviderMessages);
        Assert.Equal((int)MySqlErrorCode.DuplicateKeyEntry, exception.ProviderErrorCode);
        Assert.Contains("The operation would create a duplicate key.", exception.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("private-key", exception.ToString(), StringComparison.Ordinal);
    }

    private sealed class SqliteExceptionFactory : SQLite
    {
        // Most tests cover the portable diagnosis that remains when server messages are redacted.
        internal SqliteExceptionFactory(bool redactProviderMessages = true) => RedactProviderMessages = redactProviderMessages;

        internal DbaQueryExecutionException Wrap(Exception exception)
            => CreateQueryExecutionException("Failed to execute query.", "SELECT 1", exception);
    }

    private sealed class PostgreSqlExceptionFactory : PostgreSql
    {
        // Most tests cover the portable diagnosis that remains when server messages are redacted.
        internal PostgreSqlExceptionFactory(bool redactProviderMessages = true) => RedactProviderMessages = redactProviderMessages;

        internal DbaQueryExecutionException Wrap(Exception exception)
            => CreateQueryExecutionException("Failed to execute stored procedure.", "secret_procedure", exception);
    }

    private sealed class MySqlExceptionFactory : MySql
    {
        // Most tests cover the portable diagnosis that remains when server messages are redacted.
        internal MySqlExceptionFactory(bool redactProviderMessages = true) => RedactProviderMessages = redactProviderMessages;

        internal DbaQueryExecutionException Wrap(Exception exception)
            => CreateQueryExecutionException("Failed to execute query.", "SELECT 1", exception);
    }

    private sealed class OracleExceptionFactory : DBAClientX.Oracle
    {
        // Most tests cover the portable diagnosis that remains when server messages are redacted.
        internal OracleExceptionFactory(bool redactProviderMessages = true) => RedactProviderMessages = redactProviderMessages;

        internal DbaQueryExecutionException Wrap(Exception exception)
            => CreateQueryExecutionException("Failed to execute query.", "SELECT 1", exception);
    }

}
