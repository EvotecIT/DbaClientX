using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;

namespace DBAClientX;

public partial class SqlServer
{
    private SqlConnection? _sessionConnection;
    private string? _sessionConnectionString;

    /// <summary>Gets a value indicating whether calls on this client share one open session connection.</summary>
    public bool IsSessionActive
    {
        get
        {
            lock (_syncRoot)
            {
                return _sessionConnection != null;
            }
        }
    }

    /// <summary>
    /// Opens one connection that later calls with the same connection string reuse until <see cref="EndSession"/>.
    /// </summary>
    /// <remarks>
    /// Session state such as temporary tables, <c>SET</c> options and the current database then carries from one call
    /// to the next, as it does between <c>GO</c> batches in SQL Server Management Studio. Calls with another connection
    /// string open their own connection, and calls that use a transaction keep using the transaction's connection.
    /// A session runs one command at a time; finish reading a reader before the next call.
    /// </remarks>
    /// <param name="connectionString">The connection string the session serves.</param>
    public virtual void BeginSession(string connectionString)
    {
        ValidateConnectionString(connectionString);
        EnsureNoSession();
        var (connection, _, _) = ResolveConnection(connectionString, useTransaction: false);
        SetSession(connection, connectionString);
    }

    /// <summary>Asynchronously opens a session connection. See <see cref="BeginSession"/>.</summary>
    /// <param name="connectionString">The connection string the session serves.</param>
    /// <param name="cancellationToken">Token used to cancel opening the connection.</param>
    public virtual async Task BeginSessionAsync(string connectionString, CancellationToken cancellationToken = default)
    {
        ValidateConnectionString(connectionString);
        EnsureNoSession();
        var (connection, _, _) = await ResolveConnectionAsync(connectionString, useTransaction: false, cancellationToken).ConfigureAwait(false);
        SetSession(connection, connectionString);
    }

    /// <summary>Closes the session connection, if one is open. Later calls open their own connections again.</summary>
    public virtual void EndSession()
    {
        var connection = TakeSession();
        if (connection != null)
        {
            DisposeConnection(connection);
        }
    }

    /// <summary>Asynchronously closes the session connection, if one is open.</summary>
    public virtual async Task EndSessionAsync()
    {
        var connection = TakeSession();
        if (connection != null)
        {
            await DisposeConnectionAsync(connection).ConfigureAwait(false);
        }
    }

    private bool TryGetSessionConnection(string connectionString, out SqlConnection connection)
    {
        lock (_syncRoot)
        {
            if (_sessionConnection != null &&
                string.Equals(_sessionConnectionString, NormalizeConnectionString(connectionString), StringComparison.OrdinalIgnoreCase))
            {
                connection = _sessionConnection;
                return true;
            }
        }

        connection = null!;
        return false;
    }

    private void EnsureNoSession()
    {
        if (IsSessionActive)
        {
            throw new InvalidOperationException("A session is already open on this client. End it before starting another.");
        }
    }

    private void SetSession(SqlConnection connection, string connectionString)
    {
        lock (_syncRoot)
        {
            if (_sessionConnection == null)
            {
                _sessionConnection = connection;
                _sessionConnectionString = NormalizeConnectionString(connectionString);
                return;
            }
        }

        DisposeConnection(connection);
        throw new InvalidOperationException("A session is already open on this client. End it before starting another.");
    }

    private SqlConnection? TakeSession()
    {
        lock (_syncRoot)
        {
            var connection = _sessionConnection;
            _sessionConnection = null;
            _sessionConnectionString = null;
            return connection;
        }
    }
}
