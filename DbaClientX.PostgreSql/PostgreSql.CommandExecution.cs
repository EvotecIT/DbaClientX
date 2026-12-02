using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using Npgsql;
using NpgsqlTypes;

namespace DBAClientX;

public partial class PostgreSql
{
    private sealed class NpgsqlParameterTypeMap : Dictionary<string, DbType>
    {
        public NpgsqlParameterTypeMap(IDictionary<string, NpgsqlDbType> providerTypes)
            : base(providerTypes.Count, StringComparer.OrdinalIgnoreCase)
        {
            ProviderTypes = new Dictionary<string, NpgsqlDbType>(providerTypes, StringComparer.OrdinalIgnoreCase);
            foreach (var pair in providerTypes)
            {
                var parameter = new NpgsqlParameter { NpgsqlDbType = pair.Value };
                this[pair.Key] = parameter.DbType;
            }
        }

        public IDictionary<string, NpgsqlDbType> ProviderTypes { get; }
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
        IDictionary<string, NpgsqlDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateCommandText(query);
        var connectionString = BuildConnectionString(host, database, username, password);
        return Query(connectionString, query, parameters, useTransaction, parameterTypes, parameterDirections);
    }

    /// <summary>
    /// Executes a SQL query using a full PostgreSQL connection string and materializes the result using the shared pipeline.
    /// </summary>
    public virtual object? Query(
        string connectionString,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, NpgsqlDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateConnectionString(connectionString);
        ValidateCommandText(query);

        NpgsqlConnection? connection = null;
        NpgsqlTransaction? transaction = null;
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
    /// Executes a scalar SQL command and returns the first column of the first row in the result set.
    /// </summary>
    public virtual object? ExecuteScalar(
        string host,
        string database,
        string username,
        string password,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, NpgsqlDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateCommandText(query);
        var connectionString = BuildConnectionString(host, database, username, password);
        return ExecuteScalar(connectionString, query, parameters, useTransaction, parameterTypes, parameterDirections);
    }

    /// <summary>
    /// Executes a scalar SQL command using a full PostgreSQL connection string and returns the first column of the first row in the result set.
    /// </summary>
    public virtual object? ExecuteScalar(
        string connectionString,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, NpgsqlDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateConnectionString(connectionString);
        ValidateCommandText(query);

        NpgsqlConnection? connection = null;
        NpgsqlTransaction? transaction = null;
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
    /// Executes a SQL command that does not produce a result set (such as <c>INSERT</c>, <c>UPDATE</c>, or <c>DELETE</c>).
    /// </summary>
    public virtual int ExecuteNonQuery(
        string host,
        string database,
        string username,
        string password,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, NpgsqlDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateCommandText(query);
        var connectionString = BuildConnectionString(host, database, username, password);
        return ExecuteNonQuery(connectionString, query, parameters, useTransaction, parameterTypes, parameterDirections);
    }

    /// <summary>
    /// Executes a SQL command that does not produce a result set using a full PostgreSQL connection string.
    /// </summary>
    public virtual int ExecuteNonQuery(
        string connectionString,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, NpgsqlDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateConnectionString(connectionString);
        ValidateCommandText(query);

        NpgsqlConnection? connection = null;
        NpgsqlTransaction? transaction = null;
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

    private (NpgsqlConnection Connection, NpgsqlTransaction? Transaction, bool Dispose) ResolveConnection(string connectionString, bool useTransaction)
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

        var connection = CreateMessagingConnection(connectionString);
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
        if (command is not NpgsqlCommand npgsqlCommand || parameterTypes is not NpgsqlParameterTypeMap npgsqlTypes)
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
            var parameter = new NpgsqlParameter
            {
                ParameterName = pair.Key,
                Value = value
            };

            if (TryGetDictionaryValue(npgsqlTypes.ProviderTypes, pair.Key, out var providerType))
            {
                parameter.NpgsqlDbType = providerType;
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

            npgsqlCommand.Parameters.Add(parameter);
        }
    }

    internal static IDictionary<string, DbType>? ConvertParameterTypes(IDictionary<string, NpgsqlDbType>? types)
        => types == null ? null : new NpgsqlParameterTypeMap(types);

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
    protected override string? GetProviderSqlState(Exception exception)
        => FindPostgresException(exception)?.SqlState ?? base.GetProviderSqlState(exception);

    /// <inheritdoc />
    protected override IReadOnlyList<DbaProviderMessage>? GetProviderMessages(Exception exception)
    {
        // Only server-reported errors; client-side Npgsql failures keep the portable diagnosis.
        if (FindPostgresException(exception) is not PostgresException postgresException) return base.GetProviderMessages(exception);

        string severity = string.IsNullOrEmpty(postgresException.InvariantSeverity) ? postgresException.Severity : postgresException.InvariantSeverity;
        return new[]
        {
            new DbaProviderMessage(
                postgresException.MessageText,
                sqlState: postgresException.SqlState,
                severity: severity,
                detail: postgresException.Detail,
                hint: postgresException.Hint,
                position: postgresException.Position,
                header: $"{severity} {postgresException.SqlState}".Trim())
        };
    }

    /// <summary>
    /// Creates a command connection that reports server notices, such as <c>RAISE NOTICE</c> output, through
    /// <see cref="DatabaseClientBase.ProviderMessageReceived"/>.
    /// </summary>
    private NpgsqlConnection CreateMessagingConnection(string connectionString)
    {
        var connection = CreateConnection(connectionString);
        // A connection factory may hand back the same connection again; never subscribe twice.
        connection.Notice -= OnPostgresNotice;
        connection.Notice += OnPostgresNotice;
        return connection;
    }

    private void OnPostgresNotice(object sender, NpgsqlNoticeEventArgs e)
        => OnProviderMessageReceived(CreateProviderMessage(e.Notice));

    internal static DbaProviderMessage CreateProviderMessage(PostgresNotice notice)
    {
        string severity = string.IsNullOrEmpty(notice.InvariantSeverity) ? notice.Severity : notice.InvariantSeverity;
        // NOTICE and INFO read like SQL Server PRINT output; WARNING and the rest keep psql's severity heading.
        bool plain = severity is "NOTICE" or "INFO" or "LOG" or "DEBUG";
        return new DbaProviderMessage(
            notice.MessageText,
            sqlState: notice.SqlState,
            severity: severity,
            detail: notice.Detail,
            hint: notice.Hint,
            position: notice.Position,
            header: plain ? null : $"{severity} {notice.SqlState}".Trim());
    }

    /// <inheritdoc />
    protected override DbaProviderErrorKind GetProviderErrorKind(Exception exception)
    {
        if (FindPostgresException(exception) is PostgresException postgresException)
        {
            return (postgresException.SqlState, postgresException.Routine, postgresException.MessageText) switch
            {
                (PostgresErrorCodes.InvalidPassword or PostgresErrorCodes.InvalidAuthorizationSpecification, _, _) =>
                    DbaProviderErrorKind.AuthenticationFailed,
                (PostgresErrorCodes.InsufficientPrivilege, _, _) => DbaProviderErrorKind.PermissionDenied,
                (PostgresErrorCodes.InvalidCatalogName, _, _) => DbaProviderErrorKind.DatabaseUnavailable,
                (PostgresErrorCodes.TooManyConnections, _, _) => DbaProviderErrorKind.ConnectionLimitReached,
                (PostgresErrorCodes.StringDataRightTruncation, _, _) => DbaProviderErrorKind.ValueTooLong,
                (PostgresErrorCodes.SyntaxError, _, _) => DbaProviderErrorKind.SyntaxError,
                (PostgresErrorCodes.UndefinedColumn, _, _) => DbaProviderErrorKind.MissingColumn,
                (PostgresErrorCodes.UniqueViolation, _, _) => DbaProviderErrorKind.UniqueViolation,
                (PostgresErrorCodes.ForeignKeyViolation, _, _) => DbaProviderErrorKind.ForeignKeyViolation,
                (PostgresErrorCodes.NotNullViolation, _, _) => DbaProviderErrorKind.NotNullViolation,
                (PostgresErrorCodes.CheckViolation, _, _) => DbaProviderErrorKind.ConstraintViolation,
                (PostgresErrorCodes.DeadlockDetected, _, _) => DbaProviderErrorKind.Deadlock,
                // This SQLSTATE also covers standby recovery conflicts that can close the connection.
                (PostgresErrorCodes.SerializationFailure, _, _) => DbaProviderErrorKind.ConcurrencyConflict,
                // These SQLSTATEs can also describe cancellation, an unavailable lock, or a user-defined error.
                (PostgresErrorCodes.QueryCanceled, "ProcessInterrupts", "canceling statement due to statement timeout") or
                (PostgresErrorCodes.LockNotAvailable, "ProcessInterrupts", "canceling statement due to lock timeout") =>
                    DbaProviderErrorKind.Timeout,
                (string state, _, _) when PostgreSqlTableCopyAdapter.IsMissingTableSqlState(state) => DbaProviderErrorKind.MissingTable,
                _ => base.GetProviderErrorKind(exception)
            };
        }

        return exception switch
        {
            NpgsqlException { InnerException: TimeoutException } => DbaProviderErrorKind.Timeout,
            // Npgsql can also report authentication failures outside TLS. Match its TLS-specific context.
            NpgsqlException { Message: "Exception while performing SSL handshake", InnerException: not OperationCanceledException } =>
                DbaProviderErrorKind.TlsHandshakeFailed,
            NpgsqlException { Message: "SSL connection requested. No SSL enabled connection from this host is configured." } =>
                DbaProviderErrorKind.TlsHandshakeFailed,
            _ => base.GetProviderErrorKind(exception)
        };
    }

    private static PostgresException? FindPostgresException(Exception exception)
    {
        for (Exception? current = exception; current != null; current = current.InnerException)
        {
            // Npgsql preserves mixed multi-host failures as an aggregate. Its first cause is not representative.
            if (current is AggregateException { InnerExceptions.Count: > 1 }) break;
            if (current is PostgresException postgresException) return postgresException;
        }
        return null;
    }
}
