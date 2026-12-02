using System;
using System.Collections.Generic;
using System.Data;
using Microsoft.Data.SqlClient;

namespace DBAClientX;

public partial class SqlServer
{
    /// <summary>
    /// Executes a SQL query and materializes the result using the shared <see cref="DatabaseClientBase"/> pipeline.
    /// </summary>
    public virtual object? Query(
        string serverOrInstance,
        string database,
        bool integratedSecurity,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, SqlDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null,
        string? username = null,
        string? password = null)
    {
        ValidateCommandText(query);
        var connectionString = BuildConnectionString(serverOrInstance, database, integratedSecurity, username, password);
        return Query(connectionString, query, parameters, useTransaction, parameterTypes, parameterDirections);
    }

    /// <summary>
    /// Executes a SQL query using a full SQL Server connection string and materializes the result using the shared pipeline.
    /// </summary>
    public virtual object? Query(
        string connectionString,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, SqlDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateConnectionString(connectionString);
        ValidateCommandText(query);

        SqlConnection? connection = null;
        SqlTransaction? transaction = null;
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
    /// Executes a SQL query that returns a single scalar value.
    /// </summary>
    public virtual object? ExecuteScalar(
        string serverOrInstance,
        string database,
        bool integratedSecurity,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, SqlDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null,
        string? username = null,
        string? password = null)
    {
        ValidateCommandText(query);
        var connectionString = BuildConnectionString(serverOrInstance, database, integratedSecurity, username, password);
        return ExecuteScalar(connectionString, query, parameters, useTransaction, parameterTypes, parameterDirections);
    }

    /// <summary>
    /// Executes a SQL query using a full SQL Server connection string and returns a single scalar value.
    /// </summary>
    public virtual object? ExecuteScalar(
        string connectionString,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, SqlDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateConnectionString(connectionString);
        ValidateCommandText(query);

        SqlConnection? connection = null;
        SqlTransaction? transaction = null;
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
    /// Executes a SQL statement that does not return a result set (for example, <c>INSERT</c>, <c>UPDATE</c>, or <c>DELETE</c>).
    /// </summary>
    public virtual int ExecuteNonQuery(
        string serverOrInstance,
        string database,
        bool integratedSecurity,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, SqlDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null,
        string? username = null,
        string? password = null)
    {
        ValidateCommandText(query);
        var connectionString = BuildConnectionString(serverOrInstance, database, integratedSecurity, username, password);
        return ExecuteNonQuery(connectionString, query, parameters, useTransaction, parameterTypes, parameterDirections);
    }

    /// <summary>
    /// Executes a SQL statement using a full SQL Server connection string.
    /// </summary>
    public virtual int ExecuteNonQuery(
        string connectionString,
        string query,
        IDictionary<string, object?>? parameters = null,
        bool useTransaction = false,
        IDictionary<string, SqlDbType>? parameterTypes = null,
        IDictionary<string, ParameterDirection>? parameterDirections = null)
    {
        ValidateConnectionString(connectionString);
        ValidateCommandText(query);

        SqlConnection? connection = null;
        SqlTransaction? transaction = null;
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

    /// <inheritdoc />
    protected override int? GetProviderErrorCode(Exception exception)
        => FindSqlException(exception)?.Number ?? base.GetProviderErrorCode(exception);

    /// <inheritdoc />
    protected override IReadOnlyList<DbaProviderMessage>? GetProviderMessages(Exception exception)
    {
        if (FindSqlException(exception) is not SqlException sqlException) return base.GetProviderMessages(exception);
        if (sqlException.Errors.Count == 0) return new[] { new DbaProviderMessage(sqlException.Message, sqlException.Number) };

        var messages = new List<DbaProviderMessage>(sqlException.Errors.Count);
        foreach (SqlError error in sqlException.Errors) messages.Add(CreateProviderMessage(error));
        return messages;
    }

    /// <summary>Converts a SQL Server error or informational message into the shape SSMS and sqlcmd print.</summary>
    internal static DbaProviderMessage CreateProviderMessage(SqlError error)
    {
        // Like SSMS, informational messages (severity 10 and below, such as PRINT) show only their text.
        string? header = null;
        if (error.Class > 10)
        {
            string procedure = string.IsNullOrEmpty(error.Procedure) ? string.Empty : $", Procedure {error.Procedure}";
            header = string.Format(
                System.Globalization.CultureInfo.InvariantCulture,
                "Msg {0}, Level {1}, State {2}{3}, Line {4}",
                error.Number, error.Class, error.State, procedure, error.LineNumber);
        }

        return new DbaProviderMessage(
            error.Message,
            number: error.Number,
            level: error.Class,
            state: error.State,
            lineNumber: error.LineNumber,
            procedure: error.Procedure,
            header: header);
    }

    private void OnSqlInfoMessage(object sender, SqlInfoMessageEventArgs e)
    {
        foreach (SqlError error in e.Errors) OnProviderMessageReceived(CreateProviderMessage(error));
    }

    /// <inheritdoc />
    protected override DbaProviderErrorKind GetProviderErrorKind(Exception exception)
    {
        if (FindSqlException(exception) is not SqlException sqlException)
        {
            return base.GetProviderErrorKind(exception);
        }

        // Managed SNI uses the same number for every TLS AuthenticationException.
        const int untrustedRoot = DbaQueryExecutionException.UntrustedRootHResult;
        return sqlException.Number switch
        {
            untrustedRoot when sqlException.InnerException is System.ComponentModel.Win32Exception native &&
                native.NativeErrorCode == untrustedRoot => DbaProviderErrorKind.CertificateValidationFailed,
            untrustedRoot => DbaProviderErrorKind.TlsHandshakeFailed,
            // SSPI reports this for both TLS certificate names and Windows authentication SPNs.
            unchecked((int)0x80090322) => DbaProviderErrorKind.TargetPrincipalMismatch,
            102 or 156 => DbaProviderErrorKind.SyntaxError,
            137 => DbaProviderErrorKind.UndeclaredVariable,
            207 => DbaProviderErrorKind.MissingColumn,
            515 => DbaProviderErrorKind.NotNullViolation,
            // Error 547 covers both foreign key and check constraints.
            547 => DbaProviderErrorKind.ConstraintViolation,
            1205 => DbaProviderErrorKind.Deadlock,
            2601 or 2627 => DbaProviderErrorKind.UniqueViolation,
            8152 or 2628 => DbaProviderErrorKind.ValueTooLong,
            18456 => DbaProviderErrorKind.AuthenticationFailed,
            4060 => DbaProviderErrorKind.DatabaseUnavailable,
            229 or 297 or 300 or 15562 => DbaProviderErrorKind.PermissionDenied,
            -2 => DbaProviderErrorKind.Timeout,
            int number when SqlServerTableCopyAdapter.IsMissingTableErrorNumber(number) => DbaProviderErrorKind.MissingTable,
            _ => DbaProviderErrorKind.Unknown
        };
    }

    private static SqlException? FindSqlException(Exception exception)
    {
        for (Exception? current = exception; current != null; current = current.InnerException)
            if (current is SqlException sqlException) return sqlException;
        return null;
    }
}
