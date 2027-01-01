using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using Microsoft.Data.Sqlite;

namespace DBAClientX;

public partial class SQLite
{
    /// <summary>
    /// Executes a SQL query and materializes the result using the shared <see cref="DatabaseClientBase"/> pipeline.
    /// </summary>
    public virtual object? Query(
        string database,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, SqliteType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateCommandText(query);
        var connectionString = BuildOperationalConnectionString(database);

        SqliteConnection? connection = null;
        SqliteTransaction? transaction = null;
        var dispose = false;
        try
        {
            (connection, transaction, dispose) = ResolveConnection(connectionString, useTransaction);
            var dbTypes = ConvertParameterTypes(parameterTypes);
            return base.ExecuteQuery(connection, transaction, query, parameters, dbTypes, parameterDirections);
        }
        catch (Exception ex)
        {
            throw CreateQueryExecutionException("Failed to execute query.", query, ex);
        }
        finally
        {
            if (dispose)
            {
                connection?.Dispose();
            }
        }
    }

    /// <summary>
    /// Executes a SQL query that returns a single scalar value.
    /// </summary>
    public virtual object? ExecuteScalar(
        string database,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, SqliteType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateCommandText(query);
        var connectionString = BuildOperationalConnectionString(database);

        SqliteConnection? connection = null;
        SqliteTransaction? transaction = null;
        var dispose = false;
        try
        {
            (connection, transaction, dispose) = ResolveConnection(connectionString, useTransaction);
            var dbTypes = ConvertParameterTypes(parameterTypes);
            return base.ExecuteScalar(connection, transaction, query, parameters, dbTypes, parameterDirections);
        }
        catch (Exception ex)
        {
            throw CreateQueryExecutionException("Failed to execute scalar query.", query, ex);
        }
        finally
        {
            if (dispose)
            {
                connection?.Dispose();
            }
        }
    }

    /// <summary>
    /// Executes a SQL query that returns a single scalar value using a SQLite connection string.
    /// </summary>
    public virtual object? ExecuteScalarWithConnectionString(
        string connectionString,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, SqliteType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateCommandText(query);
        var normalizedConnectionString = NormalizeConnectionString(connectionString);

        try
        {
            var (connection, transaction, dispose) = ResolveConnection(normalizedConnectionString, useTransaction);
            var dbTypes = ConvertParameterTypes(parameterTypes);
            if (dispose)
            {
                using (connection)
                {
                    return base.ExecuteScalar(connection, transaction, query, parameters, dbTypes, parameterDirections);
                }
            }

            return base.ExecuteScalar(connection, transaction, query, parameters, dbTypes, parameterDirections);
        }
        catch (DbaTransactionException)
        {
            throw;
        }
        catch (Exception ex) when (ex is DbException or InvalidOperationException or ArgumentException)
        {
            throw CreateQueryExecutionException("Failed to execute scalar query.", query, ex);
        }
    }

    /// <summary>
    /// Executes a SQL statement that does not return rows (for example <c>INSERT</c>, <c>UPDATE</c>, or <c>DELETE</c>).
    /// </summary>
    public virtual int ExecuteNonQuery(
        string database,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, SqliteType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateCommandText(query);
        var connectionString = BuildOperationalConnectionString(database);
        return ExecuteNonQueryCore(connectionString, query, parameters, useTransaction, parameterTypes, parameterDirections);
    }

    /// <summary>
    /// Executes a SQL statement that does not return rows using a full SQLite connection string.
    /// </summary>
    public virtual int ExecuteNonQueryWithConnectionString(
        string connectionString,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, SqliteType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateCommandText(query);
        var normalizedConnectionString = NormalizeConnectionString(connectionString);
        return ExecuteNonQueryCore(normalizedConnectionString, query, parameters, useTransaction, parameterTypes, parameterDirections);
    }

    private int ExecuteNonQueryCore(
        string connectionString,
        string query,
        IDictionary<string, object?>? parameters,
        bool useTransaction,
        IDictionary<string, SqliteType>? parameterTypes,
        IDictionary<string, ParameterDirection>? parameterDirections)
    {
        SqliteConnection? connection = null;
        SqliteTransaction? transaction = null;
        var dispose = false;
        try
        {
            (connection, transaction, dispose) = ResolveConnection(connectionString, useTransaction);
            var dbTypes = ConvertParameterTypes(parameterTypes);
            return base.ExecuteNonQuery(connection, transaction, query, parameters, dbTypes, parameterDirections);
        }
        catch (Exception ex)
        {
            throw CreateQueryExecutionException("Failed to execute non-query.", query, ex);
        }
        finally
        {
            if (dispose)
            {
                connection?.Dispose();
            }
        }
    }

    private (SqliteConnection Connection, SqliteTransaction? Transaction, bool Dispose) ResolveConnection(string connectionString, bool useTransaction, int? busyTimeoutMs = null, bool retainTimeoutUpdates = false)
    {
        if (useTransaction)
        {
            lock (_syncRoot)
            {
                if (_transaction == null || _transactionConnection == null)
                {
                    throw new DbaTransactionException("Transaction has not been started.");
                }

                var normalizedConnectionString = NormalizeConnectionString(connectionString);
                if (_transactionConnectionString != null && !string.Equals(_transactionConnectionString, normalizedConnectionString, TransactionTargetComparison))
                {
                    throw new DbaTransactionException("The requested connection details do not match the active transaction.");
                }

                return (_transactionConnection, _transaction, false);
            }
        }

        return SqliteTransientRetry.Run(() =>
        {
            var connection = CreateConfiguredConnection(connectionString);
            try
            {
                OpenConnectionWithDiagnostics(connection);
                ApplyBusyTimeout(connection, ResolveConnectionBusyTimeout(connectionString, busyTimeoutMs));
                ApplyConnectionConfiguration(connection, retainTimeoutUpdates: retainTimeoutUpdates);
                return (connection, (SqliteTransaction?)null, true);
            }
            catch
            {
                connection.Dispose();
                throw;
            }
        }, CreateTransientRetryOptions());
    }

    private static IDictionary<string, DbType>? ConvertParameterTypes(IDictionary<string, SqliteType>? types) =>
        types == null ? null : new SqliteParameterTypeMap(types);

    /// <inheritdoc />
    protected override void AddParameters(DbCommand command, IDictionary<string, object?>? parameters, IDictionary<string, DbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        base.AddParameters(command, parameters, parameterTypes, parameterDirections);
        if (parameterTypes is not SqliteParameterTypeMap sqliteTypes || parameters == null)
        {
            return;
        }

        // The storage class is taken from SqliteType only: DbType alone stores a Guid sent as Blob as text.
        foreach (SqliteParameter parameter in command.Parameters)
        {
            if (TryGetDictionaryValue(sqliteTypes.ProviderTypes, parameter.ParameterName, out var sqliteType))
            {
                parameter.SqliteType = sqliteType;
            }
        }
    }

    private sealed class SqliteParameterTypeMap : Dictionary<string, DbType>
    {
        public SqliteParameterTypeMap(IDictionary<string, SqliteType> providerTypes)
            : base(DbTypeConverter.ConvertParameterTypes(providerTypes, static () => new SqliteParameter(), static (p, t) => p.SqliteType = t)!)
            => ProviderTypes = providerTypes;

        public IDictionary<string, SqliteType> ProviderTypes { get; }
    }

    /// <inheritdoc />
    /// <remarks>
    /// SQLite is dynamically typed: a result column can mix NULL, INTEGER, REAL, TEXT, and BLOB values across rows
    /// (for example <c>PRAGMA table_info</c> defaults), and the reported field type only reflects the first row.
    /// </remarks>
    protected override bool AdaptResultColumnTypesToValues => true;

    /// <inheritdoc />
    protected override int? GetProviderErrorCode(Exception exception)
        => FindSqliteException(exception)?.SqliteErrorCode ?? base.GetProviderErrorCode(exception);

    /// <inheritdoc />
    protected override IReadOnlyList<DbaProviderMessage>? GetProviderMessages(Exception exception)
        => FindSqliteException(exception) is SqliteException sqliteException
            ? new[] { new DbaProviderMessage(sqliteException.Message, number: sqliteException.SqliteErrorCode) }
            : base.GetProviderMessages(exception);

    /// <inheritdoc />
    protected override DbaProviderErrorKind GetProviderErrorKind(Exception exception)
    {
        if (FindSqliteException(exception) is not SqliteException sqliteException)
        {
            return base.GetProviderErrorKind(exception);
        }

        switch (sqliteException.SqliteErrorCode)
        {
            case 5: // SQLITE_BUSY
                return sqliteException.SqliteExtendedErrorCode == 517 // SQLITE_BUSY_SNAPSHOT
                    ? DbaProviderErrorKind.StaleSnapshot
                    : DbaProviderErrorKind.DatabaseBusy;
            case 6: // SQLITE_LOCKED
                return DbaProviderErrorKind.DatabaseLocked;
            case 8: // SQLITE_READONLY
                return DbaProviderErrorKind.ReadOnlyDatabase;
            case 13: // SQLITE_FULL
                return DbaProviderErrorKind.StorageFull;
            case 19: // SQLITE_CONSTRAINT
                return sqliteException.SqliteExtendedErrorCode switch
                {
                    1555 or 2067 or 2579 => DbaProviderErrorKind.UniqueViolation, // PRIMARYKEY, UNIQUE, ROWID
                    787 => DbaProviderErrorKind.ForeignKeyViolation, // FOREIGNKEY
                    1299 => DbaProviderErrorKind.NotNullViolation, // NOTNULL
                    _ => DbaProviderErrorKind.ConstraintViolation
                };
        }

        if (sqliteException.SqliteErrorCode == 1)
        {
            if (SQLiteTableCopyAdapter.IsMissingTableError(sqliteException.SqliteErrorCode, sqliteException.Message))
                return DbaProviderErrorKind.MissingTable;
            if (sqliteException.Message.Contains("no such column:", StringComparison.OrdinalIgnoreCase) ||
                sqliteException.Message.Contains("has no column named ", StringComparison.OrdinalIgnoreCase))
                return DbaProviderErrorKind.MissingColumn;
            if (sqliteException.Message.Contains("duplicate column name:", StringComparison.OrdinalIgnoreCase))
                return DbaProviderErrorKind.DuplicateColumn;
        }

        return base.GetProviderErrorKind(exception);
    }

    private static SqliteException? FindSqliteException(Exception exception)
    {
        for (Exception? current = exception; current != null; current = current.InnerException)
        {
            if (current is SqliteException sqliteException)
            {
                return sqliteException;
            }
        }

        return null;
    }
}
