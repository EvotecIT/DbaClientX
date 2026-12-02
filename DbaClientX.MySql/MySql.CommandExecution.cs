using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using MySqlConnector;

namespace DBAClientX;

public partial class MySql
{
    private sealed class MySqlParameterTypeMap : Dictionary<string, DbType>
    {
        public MySqlParameterTypeMap(IDictionary<string, MySqlDbType> providerTypes)
            : base(providerTypes.Count, StringComparer.OrdinalIgnoreCase)
        {
            ProviderTypes = new Dictionary<string, MySqlDbType>(providerTypes, StringComparer.OrdinalIgnoreCase);
            foreach (var pair in providerTypes)
            {
                var parameter = new MySqlParameter { MySqlDbType = pair.Value };
                this[pair.Key] = parameter.DbType;
            }
        }

        public IDictionary<string, MySqlDbType> ProviderTypes { get; }
    }

    /// <summary>
    /// Executes a SQL query and materializes the result using the shared <see cref="DatabaseClientBase"/> pipeline.
    /// </summary>
    public virtual object? Query(
        string host,
        string database,
        string username,
        string password,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, MySqlDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateCommandText(query);
        var connectionString = BuildConnectionString(host, database, username, password);
        return Query(connectionString, query, parameters, useTransaction, parameterTypes, parameterDirections);
    }

    /// <summary>
    /// Executes a SQL query using a full MySQL connection string and materializes the result using the shared pipeline.
    /// </summary>
    public virtual object? Query(
        string connectionString,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, MySqlDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateConnectionString(connectionString);
        ValidateCommandText(query);

        MySqlConnection? connection = null;
        MySqlTransaction? transaction = null;
        var dispose = false;
        try
        {
            (connection, transaction, dispose) = ResolveConnection(connectionString, useTransaction);
            var dbTypes = ConvertParameterTypes(parameterTypes);
            return ExecuteQuery(connection, transaction, query, parameters, dbTypes, parameterDirections);
        }
        catch (Exception ex)
        {
            throw CreateQueryExecutionException("Failed to execute query.", query, ex);
        }
        finally
        {
            if (dispose)
            {
                DisposeConnection(connection!);
            }
        }
    }

    /// <summary>
    /// Executes a SQL query and returns the first column of the first row in the result set.
    /// </summary>
    public virtual object? ExecuteScalar(
        string host,
        string database,
        string username,
        string password,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, MySqlDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateCommandText(query);
        var connectionString = BuildConnectionString(host, database, username, password);
        return ExecuteScalar(connectionString, query, parameters, useTransaction, parameterTypes, parameterDirections);
    }

    /// <summary>
    /// Executes a SQL query using a full MySQL connection string and returns the first column of the first row in the result set.
    /// </summary>
    public virtual object? ExecuteScalar(
        string connectionString,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, MySqlDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateConnectionString(connectionString);
        ValidateCommandText(query);

        MySqlConnection? connection = null;
        MySqlTransaction? transaction = null;
        var dispose = false;
        try
        {
            (connection, transaction, dispose) = ResolveConnection(connectionString, useTransaction);
            var dbTypes = ConvertParameterTypes(parameterTypes);
            return ExecuteScalar(connection, transaction, query, parameters, dbTypes, parameterDirections);
        }
        catch (Exception ex)
        {
            throw CreateQueryExecutionException("Failed to execute scalar query.", query, ex);
        }
        finally
        {
            if (dispose)
            {
                DisposeConnection(connection!);
            }
        }
    }

    /// <summary>
    /// Executes a SQL statement that does not produce a result set.
    /// </summary>
    public virtual int ExecuteNonQuery(
        string host,
        string database,
        string username,
        string password,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, MySqlDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateCommandText(query);
        var connectionString = BuildConnectionString(host, database, username, password);
        return ExecuteNonQuery(connectionString, query, parameters, useTransaction, parameterTypes, parameterDirections);
    }

    /// <summary>
    /// Executes a SQL statement that does not produce a result set using a full MySQL connection string.
    /// </summary>
    public virtual int ExecuteNonQuery(
        string connectionString,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, MySqlDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateConnectionString(connectionString);
        ValidateCommandText(query);
        MySqlConnection? connection = null;
        MySqlTransaction? transaction = null;
        var dispose = false;
        try
        {
            (connection, transaction, dispose) = ResolveConnection(connectionString, useTransaction);
            var dbTypes = ConvertParameterTypes(parameterTypes);
            return ExecuteNonQuery(connection, transaction, query, parameters, dbTypes, parameterDirections);
        }
        catch (Exception ex)
        {
            throw CreateQueryExecutionException("Failed to execute non-query.", query, ex);
        }
        finally
        {
            if (dispose)
            {
                DisposeConnection(connection!);
            }
        }
    }

    private (MySqlConnection Connection, MySqlTransaction? Transaction, bool Dispose) ResolveConnection(string connectionString, bool useTransaction)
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
                if (_transactionConnectionString != null && !string.Equals(_transactionConnectionString, normalizedConnectionString, StringComparison.OrdinalIgnoreCase))
                {
                    throw new DbaTransactionException("The requested connection details do not match the active transaction.");
                }

                return (_transactionConnection, _transaction, false);
            }
        }

        var connection = CreateConnection(connectionString);
        try
        {
            OpenConnection(connection);
            return (connection, null, true);
        }
        catch
        {
            DisposeConnection(connection);
            throw;
        }
    }

    /// <inheritdoc />
    protected override void AddParameters(DbCommand command, IDictionary<string, object?>? parameters, IDictionary<string, DbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        if (command is not MySqlCommand mySqlCommand || parameterTypes is not MySqlParameterTypeMap mySqlTypes)
        {
            base.AddParameters(command, parameters, parameterTypes, parameterDirections);
            return;
        }

        if (parameters == null)
        {
            return;
        }

        foreach (var pair in parameters)
        {
            object value = DbaParameterValue.Unwrap(pair.Value, out DbaParameterValue? metadata);
            var parameter = new MySqlParameter
            {
                ParameterName = pair.Key,
                Value = value
            };

            if (TryGetDictionaryValue(mySqlTypes.ProviderTypes, pair.Key, out var providerType))
            {
                parameter.MySqlDbType = providerType;
            }
            else if (TryGetDictionaryValue(parameterTypes, pair.Key, out var explicitType))
            {
                parameter.DbType = explicitType;
            }
            else if (metadata?.Type is DbType metadataType)
            {
                parameter.DbType = metadataType;
            }
            else
            {
                parameter.DbType = InferParameterDbType(value);
            }

            DbaParameterValue.ApplySize(parameter, metadata);
            if (TryGetDictionaryValue(parameterDirections, pair.Key, out var direction))
            {
                parameter.Direction = direction;
            }

            mySqlCommand.Parameters.Add(parameter);
        }
    }

    internal static IDictionary<string, DbType>? ConvertParameterTypes(IDictionary<string, MySqlDbType>? types)
        => types == null ? null : new MySqlParameterTypeMap(types);

    private static DbType InferParameterDbType(object? value)
    {
        if (value == null || value == DBNull.Value) return DbType.Object;
        if (value is Guid) return DbType.Guid;
        if (value is byte[]) return DbType.Binary;
        if (value is TimeSpan) return DbType.Time;
        if (value is DateTimeOffset) return DbType.DateTimeOffset;

        return Type.GetTypeCode(value.GetType()) switch
        {
            TypeCode.Byte => DbType.Byte,
            TypeCode.SByte => DbType.SByte,
            TypeCode.Int16 => DbType.Int16,
            TypeCode.Int32 => DbType.Int32,
            TypeCode.Int64 => DbType.Int64,
            TypeCode.UInt16 => DbType.UInt16,
            TypeCode.UInt32 => DbType.UInt32,
            TypeCode.UInt64 => DbType.UInt64,
            TypeCode.Decimal => DbType.Decimal,
            TypeCode.Double => DbType.Double,
            TypeCode.Single => DbType.Single,
            TypeCode.Boolean => DbType.Boolean,
            TypeCode.String => DbType.String,
            TypeCode.Char => DbType.StringFixedLength,
            TypeCode.DateTime => DbType.DateTime,
            _ => DbType.Object
        };
    }

    /// <inheritdoc />
    protected override int? GetProviderErrorCode(Exception exception)
        => FindMySqlException(exception) is MySqlException mySqlException
            ? (int)mySqlException.ErrorCode
            : base.GetProviderErrorCode(exception);

    /// <inheritdoc />
    protected override string? GetProviderSqlState(Exception exception)
        => FindMySqlException(exception)?.SqlState ?? base.GetProviderSqlState(exception);

    /// <inheritdoc />
    protected override IReadOnlyList<DbaProviderMessage>? GetProviderMessages(Exception exception)
    {
        if (FindMySqlException(exception) is not MySqlException mySqlException) return base.GetProviderMessages(exception);

        int code = (int)mySqlException.ErrorCode;
        string? sqlState = mySqlException.SqlState;
        // The same heading the mysql client prints: ERROR 1054 (42S22).
        string header = string.IsNullOrEmpty(sqlState)
            ? $"ERROR {code.ToString(System.Globalization.CultureInfo.InvariantCulture)}"
            : $"ERROR {code.ToString(System.Globalization.CultureInfo.InvariantCulture)} ({sqlState})";
        return new[] { new DbaProviderMessage(mySqlException.Message, number: code, sqlState: sqlState, header: header) };
    }

    /// <inheritdoc />
    protected override DbaProviderErrorKind GetProviderErrorKind(Exception exception)
    {
        if (FindMySqlException(exception) is not MySqlException mySqlException)
        {
            return base.GetProviderErrorKind(exception);
        }

        return mySqlException.ErrorCode switch
        {
            MySqlErrorCode.AccessDenied => DbaProviderErrorKind.AuthenticationFailed,
            MySqlErrorCode.ConnectionCountError => DbaProviderErrorKind.ConnectionLimitReached,
            MySqlErrorCode.UnknownDatabase => DbaProviderErrorKind.DatabaseUnavailable,
            MySqlErrorCode.DataTooLong => DbaProviderErrorKind.ValueTooLong,
            MySqlErrorCode.TableAccessDenied or MySqlErrorCode.ColumnAccessDenied => DbaProviderErrorKind.PermissionDenied,
            MySqlErrorCode.ParseError => DbaProviderErrorKind.SyntaxError,
            MySqlErrorCode.BadFieldError => DbaProviderErrorKind.MissingColumn,
            MySqlErrorCode.DuplicateKeyEntry => DbaProviderErrorKind.UniqueViolation,
            MySqlErrorCode.RowIsReferenced2 or MySqlErrorCode.NoReferencedRow2 => DbaProviderErrorKind.ForeignKeyViolation,
            MySqlErrorCode.ColumnCannotBeNull => DbaProviderErrorKind.NotNullViolation,
            // ER_CHECK_CONSTRAINT_VIOLATED is not defined in MySqlConnector's enum.
            (MySqlErrorCode)3819 => DbaProviderErrorKind.ConstraintViolation,
            MySqlErrorCode.LockDeadlock => DbaProviderErrorKind.Deadlock,
            MySqlErrorCode.CommandTimeoutExpired or MySqlErrorCode.QueryTimeout or MySqlErrorCode.LockWaitTimeout =>
                DbaProviderErrorKind.Timeout,
            // The connector shares this code across local connection errors. Server errors carry a SQLSTATE.
            MySqlErrorCode.UnableToConnectToHost when mySqlException.SqlState is null => mySqlException.Message switch
            {
                "Connect Timeout expired." or "Connect Timeout expired. All pooled connections are in use." =>
                    DbaProviderErrorKind.Timeout,
                "SSL Authentication Error" or "Server does not support SSL" or "MySQL Server rejected client certificate" or
                    "The server doesn't support the client's specified TLS versions." =>
                    DbaProviderErrorKind.TlsHandshakeFailed,
                _ => DbaProviderErrorKind.Unknown
            },
            MySqlErrorCode code when MySqlTableCopyAdapter.IsMissingTableErrorCode(code) => DbaProviderErrorKind.MissingTable,
            _ => base.GetProviderErrorKind(exception)
        };
    }

    private static MySqlException? FindMySqlException(Exception exception)
    {
        for (Exception? current = exception; current != null; current = current.InnerException)
            if (current is MySqlException mySqlException) return mySqlException;
        return null;
    }
}
