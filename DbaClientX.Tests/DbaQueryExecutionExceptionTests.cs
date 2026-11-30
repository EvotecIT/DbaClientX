using DBAClientX;
using DBAClientX.DataMovement;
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
            using var sqlite = new SQLite();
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

    private sealed class PostgreSqlExceptionFactory : PostgreSql
    {
        internal DbaQueryExecutionException Wrap(Exception exception)
            => CreateQueryExecutionException("Failed to execute stored procedure.", "secret_procedure", exception);
    }

}
