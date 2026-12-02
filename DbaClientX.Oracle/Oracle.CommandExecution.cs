using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using Oracle.ManagedDataAccess.Client;

namespace DBAClientX;

public partial class Oracle
{
    private sealed class OracleParameterTypeMap : Dictionary<string, DbType>
    {
        public OracleParameterTypeMap(IDictionary<string, OracleDbType> providerTypes)
            : base(providerTypes.Count, StringComparer.OrdinalIgnoreCase)
        {
            ProviderTypes = new Dictionary<string, OracleDbType>(providerTypes, StringComparer.OrdinalIgnoreCase);
            foreach (var pair in providerTypes)
            {
                var parameter = new OracleParameter { OracleDbType = pair.Value };
                this[pair.Key] = parameter.DbType;
            }
        }

        public IDictionary<string, OracleDbType> ProviderTypes { get; }
    }

    /// <summary>
    /// Executes a SQL query and materializes the results into the default <see cref="DatabaseClientBase"/> return format.
    /// </summary>
    public virtual object? Query(
        string host,
        string serviceName,
        string username,
        string password,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, OracleDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateCommandText(query);
        var connectionString = BuildConnectionString(host, serviceName, username, password);
        return Query(connectionString, query, parameters, useTransaction, parameterTypes, parameterDirections);
    }

    /// <summary>
    /// Executes a SQL query using a full Oracle connection string and materializes the results into the default return format.
    /// </summary>
    public virtual object? Query(
        string connectionString,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, OracleDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateConnectionString(connectionString);
        ValidateCommandText(query);

        OracleConnection? connection = null;
        OracleTransaction? transaction = null;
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
        string serviceName,
        string username,
        string password,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, OracleDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateCommandText(query);
        var connectionString = BuildConnectionString(host, serviceName, username, password);
        return ExecuteScalar(connectionString, query, parameters, useTransaction, parameterTypes, parameterDirections);
    }

    /// <summary>
    /// Executes a SQL query using a full Oracle connection string and returns the first column of the first row in the result set.
    /// </summary>
    public virtual object? ExecuteScalar(
        string connectionString,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, OracleDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateConnectionString(connectionString);
        ValidateCommandText(query);

        OracleConnection? connection = null;
        OracleTransaction? transaction = null;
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
    /// Executes a SQL statement that does not return rows, such as INSERT, UPDATE, or DELETE.
    /// </summary>
    public virtual int ExecuteNonQuery(
        string host,
        string serviceName,
        string username,
        string password,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, OracleDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateCommandText(query);
        var connectionString = BuildConnectionString(host, serviceName, username, password);
        return ExecuteNonQuery(connectionString, query, parameters, useTransaction, parameterTypes, parameterDirections);
    }

    /// <summary>
    /// Executes a SQL statement using a full Oracle connection string.
    /// </summary>
    public virtual int ExecuteNonQuery(
        string connectionString,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, OracleDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateConnectionString(connectionString);
        ValidateCommandText(query);

        OracleConnection? connection = null;
        OracleTransaction? transaction = null;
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

    private (OracleConnection Connection, OracleTransaction? Transaction, bool Dispose) ResolveConnection(string connectionString, bool useTransaction)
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
        if (command is OracleCommand bindableCommand)
        {
            bindableCommand.BindByName = true;
        }

        if (command is not OracleCommand oracleCommand || parameterTypes is not OracleParameterTypeMap oracleTypes)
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
            var parameter = new OracleParameter
            {
                ParameterName = pair.Key,
                Value = value
            };

            if (TryGetDictionaryValue(oracleTypes.ProviderTypes, pair.Key, out var providerType))
            {
                parameter.OracleDbType = providerType;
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

            oracleCommand.Parameters.Add(parameter);
        }
    }

    internal static IDictionary<string, DbType>? ConvertParameterTypes(IDictionary<string, OracleDbType>? types)
        => types == null ? null : new OracleParameterTypeMap(types);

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
        => FindOracleException(exception)?.Number ?? base.GetProviderErrorCode(exception);

    /// <inheritdoc />
    protected override IReadOnlyList<DbaProviderMessage>? GetProviderMessages(Exception exception)
    {
        if (FindOracleException(exception) is not OracleException oracleException) return base.GetProviderMessages(exception);

        // Oracle messages already start with their ORA-nnnnn code, so no separate heading is added.
        var messages = new List<DbaProviderMessage>();
        foreach (OracleError error in oracleException.Errors)
        {
            if (!string.IsNullOrWhiteSpace(error.Message)) messages.Add(new DbaProviderMessage(error.Message.Trim(), number: error.Number));
        }
        if (messages.Count == 0) messages.Add(new DbaProviderMessage(oracleException.Message.Trim(), number: oracleException.Number));
        return messages;
    }

    /// <inheritdoc />
    protected override DbaProviderErrorKind GetProviderErrorKind(Exception exception)
    {
        if (FindOracleException(exception) is not OracleException oracleException)
        {
            return base.GetProviderErrorKind(exception);
        }

        return oracleException.Number switch
        {
            1017 or 28000 or 28001 => DbaProviderErrorKind.AuthenticationFailed,
            12154 => DbaProviderErrorKind.ConnectionIdentifierUnresolved,
            12514 => DbaProviderErrorKind.ServiceNotRegistered,
            12541 => DbaProviderErrorKind.ListenerUnavailable,
            12899 => DbaProviderErrorKind.ValueTooLong,
            1031 => DbaProviderErrorKind.PermissionDenied,
            907 or 923 or 933 => DbaProviderErrorKind.SyntaxError,
            1 => DbaProviderErrorKind.UniqueViolation,
            2291 or 2292 => DbaProviderErrorKind.ForeignKeyViolation,
            1400 or 1407 => DbaProviderErrorKind.NotNullViolation,
            2290 => DbaProviderErrorKind.ConstraintViolation,
            60 => DbaProviderErrorKind.Deadlock,
            8177 => DbaProviderErrorKind.ConcurrencyConflict,
            28868 or 29024 => DbaProviderErrorKind.CertificateValidationFailed,
            28858 or 28860 => DbaProviderErrorKind.TlsHandshakeFailed,
            // ORA-01013 can also mean explicit cancellation. A timeout needs a distinct signal.
            12170 or 12535 or 12607 or 12608 or 12609 or 50000 or 50012 => DbaProviderErrorKind.Timeout,
            int number when OracleTableCopyAdapter.IsMissingTableErrorNumber(number) => DbaProviderErrorKind.MissingTable,
            _ => base.GetProviderErrorKind(exception)
        };
    }

    private static OracleException? FindOracleException(Exception exception)
    {
        for (Exception? current = exception; current != null; current = current.InnerException)
            if (current is OracleException oracleException) return oracleException;
        return null;
    }
}
