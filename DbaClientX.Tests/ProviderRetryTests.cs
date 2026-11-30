using System;
using System.Linq;
using System.Reflection;
using Microsoft.Data.SqlClient;
using MySqlConnector;
using Npgsql;
using Microsoft.Data.Sqlite;
using Oracle.ManagedDataAccess.Client;

namespace DbaClientX.Tests;

public class ProviderRetryTests
{
    private class MySqlRetryClient : DBAClientX.MySql
    {
        public T Run<T>(Func<T> operation) => ExecuteWithRetry(operation);
        public bool IsCancellation(Exception exception) => IsProviderCancellationException(exception);
    }

    internal static MySqlException CreateMySqlException(MySqlErrorCode code, Exception? innerException = null, string message = "", string? sqlState = null)
    {
        var ctor = typeof(MySqlException).GetConstructor(BindingFlags.NonPublic | BindingFlags.Instance,
            null, new[] { typeof(MySqlErrorCode), typeof(string), typeof(string), typeof(Exception) }, null)!;
        return (MySqlException)ctor.Invoke(new object?[] { code, sqlState, message, innerException });
    }

    [Fact]
    public void MySql_RetriesTransientErrors()
    {
        using var client = new MySqlRetryClient { MaxRetryAttempts = 3, RetryDelay = TimeSpan.Zero };
        var exception = CreateMySqlException(MySqlErrorCode.LockDeadlock);
        var attempts = 0;
        var result = client.Run(() =>
        {
            if (++attempts < 3)
            {
                throw exception;
            }
            return 1;
        });
        Assert.Equal(1, result);
        Assert.Equal(3, attempts);
    }

    private class PostgreSqlRetryClient : DBAClientX.PostgreSql
    {
        public T Run<T>(Func<T> operation) => ExecuteWithRetry(operation);
        public bool IsCancellation(Exception exception) => IsProviderCancellationException(exception);
    }

    [Fact]
    public void PostgreSql_RetriesTransientErrors()
    {
        using var client = new PostgreSqlRetryClient { MaxRetryAttempts = 3, RetryDelay = TimeSpan.Zero };
        var exception = new PostgresException("msg", "S", "S", "40001");
        var attempts = 0;
        var result = client.Run(() =>
        {
            if (++attempts < 3)
            {
                throw exception;
            }
            return 1;
        });
        Assert.Equal(1, result);
        Assert.Equal(3, attempts);
    }

    private class SqlServerRetryClient : DBAClientX.SqlServer
    {
        public T Run<T>(Func<T> operation) => ExecuteWithRetry(operation);
        public bool IsConnectionOpenRetryable(Exception exception) => IsConnectionOpenTransient(exception);
        public bool IsCommandRetryable(Exception exception) => IsTransient(exception);
        public bool IsCancellation(Exception exception) => IsProviderCancellationException(exception);
    }

    private static SqlException CreateSqlException(int number, byte errorClass = 0, byte state = 0, int errorCount = 1)
        => CreateSqlException(Enumerable.Repeat((number, errorClass, state), errorCount).ToArray());

    private static SqlException CreateSqlException(params (int Number, byte Class, byte State)[] errors)
        => CreateSqlException("msg", null, errors);

    internal static SqlException CreateSqlException(string message, Exception? innerException, params (int Number, byte Class, byte State)[] errors)
    {
        var errorCtor = typeof(SqlError).GetConstructors(BindingFlags.NonPublic | BindingFlags.Instance)
            .First(c => c.GetParameters().Length == 8);
        var collection = (SqlErrorCollection)typeof(SqlErrorCollection).GetConstructors(BindingFlags.NonPublic | BindingFlags.Instance)[0]
            .Invoke(null);
        foreach (var descriptor in errors)
        {
            var error = errorCtor.Invoke(new object?[]
            {
                descriptor.Number, descriptor.State, descriptor.Class, string.Empty, string.Empty, string.Empty, 1, null
            });
            typeof(SqlErrorCollection).GetMethod("Add", BindingFlags.NonPublic | BindingFlags.Instance)!
                .Invoke(collection, new[] { error });
        }
        var ctor = typeof(SqlException).GetConstructors(BindingFlags.NonPublic | BindingFlags.Instance)
            .First(c => c.GetParameters().Length == 4);
        return (SqlException)ctor.Invoke(new object?[] { message, collection, innerException, Guid.NewGuid() });
    }

    [Fact]
    public void SqlServer_RetriesTransientErrors()
    {
        using var client = new SqlServerRetryClient { MaxRetryAttempts = 3, RetryDelay = TimeSpan.Zero };
        var exception = CreateSqlException(1205);
        var attempts = 0;
        var result = client.Run(() =>
        {
            if (++attempts < 3)
            {
                throw exception;
            }
            return 1;
        });
        Assert.Equal(1, result);
        Assert.Equal(3, attempts);
    }

    [Fact]
    public void SqlServer_RetriesConnectionTimeoutsOnlyForConnectionOpen()
    {
        using var client = new SqlServerRetryClient();
        var exception = CreateSqlException(-2);
        Assert.True(client.IsConnectionOpenRetryable(exception));
        Assert.False(client.IsCommandRetryable(exception));
    }

    private class SqliteRetryClient : DBAClientX.SQLite
    {
        public T Run<T>(Func<T> operation) => ExecuteWithRetry(operation);
        public bool IsCancellation(Exception exception) => IsProviderCancellationException(exception);
    }

    [Fact]
    public void Sqlite_RetriesTransientErrors()
    {
        using var client = new SqliteRetryClient { MaxRetryAttempts = 3, RetryDelay = TimeSpan.Zero };
        var exception = new SqliteException("msg", 5);
        var attempts = 0;
        var result = client.Run(() =>
        {
            if (++attempts < 3)
            {
                throw exception;
            }
            return 1;
        });
        Assert.Equal(1, result);
        Assert.Equal(3, attempts);
    }

    private class OracleRetryClient : DBAClientX.Oracle
    {
        public T Run<T>(Func<T> operation) => ExecuteWithRetry(operation);
        public bool IsCancellation(Exception exception) => IsProviderCancellationException(exception);
    }

    internal static OracleException CreateOracleException(int number, string message = "")
    {
        var ctor = typeof(OracleException).GetConstructor(BindingFlags.NonPublic | BindingFlags.Instance,
            null, new[] { typeof(int), typeof(string), typeof(string), typeof(string), typeof(int) }, null)!;
        return (OracleException)ctor.Invoke(new object?[] { number, message, string.Empty, string.Empty, 0 });
    }

    [Fact]
    public void Oracle_RetriesTransientErrors()
    {
        using var client = new OracleRetryClient { MaxRetryAttempts = 3, RetryDelay = TimeSpan.Zero };
        var exception = CreateOracleException(12541);
        var attempts = 0;
        var result = client.Run(() =>
        {
            if (++attempts < 3)
            {
                throw exception;
            }
            return 1;
        });
        Assert.Equal(1, result);
        Assert.Equal(3, attempts);
    }

    [Fact]
    public void Sqlite_RetriesIoErrors()
    {
        using var client = new SqliteRetryClient { MaxRetryAttempts = 2, RetryDelay = TimeSpan.Zero };
        var exception = new SqliteException("disk I/O error", 10);
        var attempts = 0;

        var result = client.Run(() =>
        {
            if (++attempts < 2)
            {
                throw exception;
            }

            return 1;
        });

        Assert.Equal(1, result);
        Assert.Equal(2, attempts);
    }

    [Fact]
    public void ProviderCancellationClassifiers_RecognizeOnlyProviderCancellationCodes()
    {
        using var sqlServer = new SqlServerRetryClient();
        using var sqlite = new SqliteRetryClient();
        using var postgreSql = new PostgreSqlRetryClient();
        using var mySql = new MySqlRetryClient();
        using var oracle = new OracleRetryClient();

        Assert.True(sqlServer.IsCancellation(CreateSqlException(0, errorClass: 11, state: 0, errorCount: 1)));
        Assert.True(sqlServer.IsCancellation(CreateSqlException(0, errorClass: 11, state: 0, errorCount: 2)));
        Assert.False(sqlServer.IsCancellation(CreateSqlException(0, errorClass: 10, state: 0, errorCount: 1)));
        Assert.True(sqlite.IsCancellation(new SqliteException("interrupted", 9)));
        Assert.False(sqlite.IsCancellation(new SqliteException("busy", 5)));
        Assert.True(postgreSql.IsCancellation(new PostgresException("canceling statement due to user request", "ERROR", "ERROR", PostgresErrorCodes.QueryCanceled)));
        Assert.False(postgreSql.IsCancellation(new PostgresException("canceling statement due to statement timeout", "ERROR", "ERROR", PostgresErrorCodes.QueryCanceled)));
        Assert.False(postgreSql.IsCancellation(new PostgresException("serialization", "ERROR", "ERROR", PostgresErrorCodes.SerializationFailure)));
        Assert.True(mySql.IsCancellation(CreateMySqlException(MySqlErrorCode.QueryInterrupted)));
        Assert.False(mySql.IsCancellation(CreateMySqlException(
            MySqlErrorCode.CommandTimeoutExpired,
            CreateMySqlException(MySqlErrorCode.QueryInterrupted))));
        Assert.False(mySql.IsCancellation(CreateMySqlException(MySqlErrorCode.LockDeadlock)));
        Assert.False(oracle.IsCancellation(CreateOracleException(1013)));
        Assert.False(oracle.IsCancellation(CreateOracleException(12541)));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void SqlBackupRestoreCancellationAcceptsTerminationContextInEitherOrder(bool cancellationFirst)
    {
        using var sqlServer = new SqlServerRetryClient();
        var errors = new (int Number, byte Class, byte State)[] { (3204, 16, 1), (3013, 16, 1), (0, 11, 0) };
        if (cancellationFirst) Array.Reverse(errors);
        Assert.True(sqlServer.IsCancellation(CreateSqlException(errors)));
        Assert.False(sqlServer.IsCancellation(CreateSqlException((3204, 16, 1), (3013, 16, 1))));
    }

    [Theory]
    [InlineData(3201, 16, 2)] // Cannot open the backup device.
    [InlineData(229, 14, 5)] // Permission failure.
    [InlineData(-2, 11, 0)] // Command timeout.
    public void GenuineSqlErrorsAreNotHiddenByAnAccompanyingCancellation(int number, byte errorClass, byte state)
    {
        using var sqlServer = new SqlServerRetryClient();
        Assert.False(sqlServer.IsCancellation(CreateSqlException((number, errorClass, state), (3204, 16, 1), (3013, 16, 1), (0, 11, 0))));
    }

    [Fact]
    public void Oracle_DoesNotRetry_NonTransientErrors()
    {
        using var client = new OracleRetryClient { MaxRetryAttempts = 3, RetryDelay = TimeSpan.Zero };
        var exception = CreateOracleException(942);
        var attempts = 0;
        Assert.Throws<OracleException>(() => client.Run<int>(() =>
        {
            attempts++;
            throw exception;
        }));
        Assert.Equal(1, attempts);
    }
}
