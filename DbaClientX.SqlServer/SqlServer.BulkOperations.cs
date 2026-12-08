using System;
using System.Collections.Generic;
using System.Data;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;

namespace DBAClientX;

public partial class SqlServer
{
    /// <summary>
    /// Uses <see cref="SqlBulkCopy"/> to insert data contained in <paramref name="table"/> into the specified destination table.
    /// </summary>
    public virtual void BulkInsert(
        string serverOrInstance,
        string database,
        bool integratedSecurity,
        DataTable table,
        string destinationTable,
        SqlServerBulkInsertOptions? options,
        bool useTransaction = false,
        int? batchSize = null,
        int? bulkCopyTimeout = null,
        string? username = null,
        string? password = null)
    {
        ValidateBulkInsertInputs(table, destinationTable, batchSize, bulkCopyTimeout, options);

        var connectionString = BuildConnectionString(serverOrInstance, database, integratedSecurity, username, password);
        BulkInsert(connectionString, table, destinationTable, options, useTransaction, batchSize, bulkCopyTimeout);
    }

    /// <summary>
    /// Uses <see cref="SqlBulkCopy"/> to insert data contained in <paramref name="table"/> into the specified destination table.
    /// </summary>
    public virtual void BulkInsert(
        string serverOrInstance,
        string database,
        bool integratedSecurity,
        DataTable table,
        string destinationTable,
        bool useTransaction = false,
        int? batchSize = null,
        int? bulkCopyTimeout = null,
        string? username = null,
        string? password = null)
        => BulkInsert(serverOrInstance, database, integratedSecurity, table, destinationTable, options: null, useTransaction, batchSize, bulkCopyTimeout, username, password);

    /// <summary>
    /// Uses <see cref="SqlBulkCopy"/> to insert data using a full SQL Server connection string.
    /// </summary>
    public virtual void BulkInsert(
        string connectionString,
        DataTable table,
        string destinationTable,
        SqlServerBulkInsertOptions? options,
        bool useTransaction = false,
        int? batchSize = null,
        int? bulkCopyTimeout = null)
    {
        ValidateConnectionString(connectionString);
        ValidateBulkInsertInputs(table, destinationTable, batchSize, bulkCopyTimeout, options);
        ValidateCompatibility(connectionString, options);

        SqlConnection? connection = null;
        SqlTransaction? transaction = null;
        var dispose = false;

        try
        {
            (connection, transaction, dispose) = ResolveConnection(connectionString, useTransaction);
            EnsureAutoCreatedDestinationTable(connection!, transaction, table, destinationTable, options);
            using var bulkCopy = CreateBulkCopy(connection!, transaction, options);
            ConfigureBulkCopy(bulkCopy, table, destinationTable, batchSize, bulkCopyTimeout, options);
            using IDataReader? converted = CreateConvertedReader(connection!, transaction, table, bulkCopy.DestinationTableName, options);
            if (converted != null) WriteToServer(bulkCopy, converted);
            else WriteToServer(bulkCopy, table);
        }
        catch (DbaTransactionException)
        {
            throw;
        }
        catch (Exception ex) when (ex is not SqlServerBulkCopyLimitationException)
        {
            throw CreateQueryExecutionException("Failed to execute bulk insert.", destinationTable, ex);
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
    /// Uses <see cref="SqlBulkCopy"/> to insert data using a full SQL Server connection string.
    /// </summary>
    public virtual void BulkInsert(
        string connectionString,
        DataTable table,
        string destinationTable,
        bool useTransaction = false,
        int? batchSize = null,
        int? bulkCopyTimeout = null)
        => BulkInsert(connectionString, table, destinationTable, options: null, useTransaction, batchSize, bulkCopyTimeout);

    /// <summary>
    /// Asynchronously uses <see cref="SqlBulkCopy"/> to insert data contained in <paramref name="table"/> into the specified destination table.
    /// </summary>
    public virtual async Task BulkInsertAsync(
        string serverOrInstance,
        string database,
        bool integratedSecurity,
        DataTable table,
        string destinationTable,
        SqlServerBulkInsertOptions? options,
        bool useTransaction = false,
        int? batchSize = null,
        int? bulkCopyTimeout = null,
        CancellationToken cancellationToken = default,
        string? username = null,
        string? password = null)
    {
        ValidateBulkInsertInputs(table, destinationTable, batchSize, bulkCopyTimeout, options);

        var connectionString = BuildConnectionString(serverOrInstance, database, integratedSecurity, username, password);
        await BulkInsertAsync(connectionString, table, destinationTable, options, useTransaction, batchSize, bulkCopyTimeout, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Asynchronously uses <see cref="SqlBulkCopy"/> to insert data contained in <paramref name="table"/> into the specified destination table.
    /// </summary>
    public virtual Task BulkInsertAsync(
        string serverOrInstance,
        string database,
        bool integratedSecurity,
        DataTable table,
        string destinationTable,
        bool useTransaction = false,
        int? batchSize = null,
        int? bulkCopyTimeout = null,
        CancellationToken cancellationToken = default,
        string? username = null,
        string? password = null)
        => BulkInsertAsync(serverOrInstance, database, integratedSecurity, table, destinationTable, options: null, useTransaction, batchSize, bulkCopyTimeout, cancellationToken, username, password);

    /// <summary>
    /// Asynchronously uses <see cref="SqlBulkCopy"/> to insert data using a full SQL Server connection string.
    /// </summary>
    public virtual async Task BulkInsertAsync(
        string connectionString,
        DataTable table,
        string destinationTable,
        SqlServerBulkInsertOptions? options,
        bool useTransaction = false,
        int? batchSize = null,
        int? bulkCopyTimeout = null,
        CancellationToken cancellationToken = default)
    {
        ValidateConnectionString(connectionString);
        ValidateBulkInsertInputs(table, destinationTable, batchSize, bulkCopyTimeout, options);
        ValidateCompatibility(connectionString, options);

        SqlConnection? connection = null;
        SqlTransaction? transaction = null;
        var dispose = false;

        try
        {
            (connection, transaction, dispose) = await ResolveConnectionAsync(connectionString, useTransaction, cancellationToken).ConfigureAwait(false);
            await EnsureAutoCreatedDestinationTableAsync(connection!, transaction, table, destinationTable, options, cancellationToken).ConfigureAwait(false);
            using var bulkCopy = CreateBulkCopy(connection!, transaction, options);
            ConfigureBulkCopy(bulkCopy, table, destinationTable, batchSize, bulkCopyTimeout, options);
            using IDataReader? converted = await CreateConvertedReaderAsync(connection!, transaction, table, bulkCopy.DestinationTableName, options, cancellationToken).ConfigureAwait(false);
            await AwaitWithCallerCancellationAsync(
                () => converted != null ? WriteToServerAsync(bulkCopy, converted, cancellationToken) : WriteToServerAsync(bulkCopy, table, cancellationToken),
                cancellationToken).ConfigureAwait(false);
        }
        catch (DbaTransactionException)
        {
            throw;
        }
        catch (Exception ex) when (!IsCallerCancellation(ex, cancellationToken) && ex is not SqlServerBulkCopyLimitationException)
        {
            throw CreateQueryExecutionOrCancellationException("Failed to execute bulk insert.", destinationTable, ex, cancellationToken);
        }
        finally
        {
            await DisposeOwnedResourceAsync(connection, dispose, DisposeConnectionAsync).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Asynchronously uses <see cref="SqlBulkCopy"/> to insert data using a full SQL Server connection string.
    /// </summary>
    public virtual Task BulkInsertAsync(
        string connectionString,
        DataTable table,
        string destinationTable,
        bool useTransaction = false,
        int? batchSize = null,
        int? bulkCopyTimeout = null,
        CancellationToken cancellationToken = default)
        => BulkInsertAsync(connectionString, table, destinationTable, options: null, useTransaction, batchSize, bulkCopyTimeout, cancellationToken);

    /// <summary>
    /// Creates a configured <see cref="SqlBulkCopy"/> instance for the supplied connection and transaction.
    /// </summary>
    /// <param name="connection">An open SQL Server connection.</param>
    /// <param name="transaction">Optional transaction to enlist the bulk copy operation in.</param>
    /// <returns>A configured <see cref="SqlBulkCopy"/> instance.</returns>
    protected virtual SqlBulkCopy CreateBulkCopy(SqlConnection connection, SqlTransaction? transaction) => new(connection, SqlBulkCopyOptions.Default, transaction);

    /// <summary>
    /// Creates a configured <see cref="SqlBulkCopy"/> instance for the supplied connection, transaction, and options.
    /// </summary>
    /// <param name="connection">An open SQL Server connection.</param>
    /// <param name="transaction">Optional transaction to enlist the bulk copy operation in.</param>
    /// <param name="options">SQL Server bulk-copy options.</param>
    /// <returns>A configured <see cref="SqlBulkCopy"/> instance.</returns>
    protected virtual SqlBulkCopy CreateBulkCopy(SqlConnection connection, SqlTransaction? transaction, SqlBulkCopyOptions options) => new(connection, options, transaction);

    private SqlBulkCopy CreateBulkCopy(SqlConnection connection, SqlTransaction? transaction, SqlServerBulkInsertOptions? options)
    {
        var bulkCopyOptions = GetEffectiveBulkCopyOptions(options);
        return bulkCopyOptions == SqlBulkCopyOptions.Default
            ? CreateBulkCopy(connection, transaction)
            : CreateBulkCopy(connection, transaction, bulkCopyOptions);
    }

    // SqlBulkCopy replaces a NULL with the column default unless KeepNulls is set. A NULL must never silently become
    // a default, so KeepNulls is added unless the caller opts into defaults. Fabric Warehouse ignores the flag.
    private SqlBulkCopyOptions GetEffectiveBulkCopyOptions(SqlServerBulkInsertOptions? options)
    {
        var bulkCopyOptions = options?.BulkCopyOptions ?? SqlBulkCopyOptions.Default;
        if (options?.UseColumnDefaultsForNulls == true)
        {
            if ((bulkCopyOptions & SqlBulkCopyOptions.KeepNulls) != 0)
                throw new ArgumentException("UseColumnDefaultsForNulls cannot be combined with SqlBulkCopyOptions.KeepNulls.", nameof(options));
            return bulkCopyOptions;
        }

        return ConnectionOptions?.CompatibilityProfile == SqlServerCompatibilityProfile.FabricWarehouse
            ? bulkCopyOptions
            : bulkCopyOptions | SqlBulkCopyOptions.KeepNulls;
    }

    /// <summary>
    /// Writes the contents of <paramref name="table"/> to the server using the provided bulk copy instance.
    /// </summary>
    /// <param name="bulkCopy">The configured bulk copy instance.</param>
    /// <param name="table">Source data table.</param>
    protected virtual void WriteToServer(SqlBulkCopy bulkCopy, DataTable table) => bulkCopy.WriteToServer(table);

    /// <summary>
    /// Writes the rows exposed by <paramref name="reader"/> to the server using the provided bulk copy instance.
    /// </summary>
    /// <param name="bulkCopy">The configured bulk copy instance.</param>
    /// <param name="reader">Source data reader.</param>
    protected virtual void WriteToServer(SqlBulkCopy bulkCopy, IDataReader reader) => bulkCopy.WriteToServer(GetNativeBulkReader(reader));

    /// <summary>
    /// Asynchronously writes the contents of <paramref name="table"/> to the server using the provided bulk copy instance.
    /// </summary>
    /// <param name="bulkCopy">The configured bulk copy instance.</param>
    /// <param name="table">Source data table.</param>
    /// <param name="cancellationToken">Token used to cancel the bulk copy operation.</param>
    /// <returns>A task that completes when the transfer finishes.</returns>
    protected virtual Task WriteToServerAsync(SqlBulkCopy bulkCopy, DataTable table, CancellationToken cancellationToken) => bulkCopy.WriteToServerAsync(table, cancellationToken);

    /// <summary>
    /// Asynchronously writes the rows exposed by <paramref name="reader"/> to the server using the provided bulk copy instance.
    /// </summary>
    /// <param name="bulkCopy">The configured bulk copy instance.</param>
    /// <param name="reader">Source data reader.</param>
    /// <param name="cancellationToken">Token used to cancel the bulk copy operation.</param>
    /// <returns>A task that completes when the transfer finishes.</returns>
    /// <remarks>
    /// SqlBulkCopy's asynchronous reader path reads a <see cref="System.Data.Common.DbDataReader"/> source one asynchronous
    /// call per row and took about twice as long as the synchronous path for a 1M-row SQL Server source. The synchronous
    /// copy runs on a worker thread; cancellation aborts it at the next rows-copied notification.
    /// </remarks>
    protected virtual Task WriteToServerAsync(SqlBulkCopy bulkCopy, IDataReader reader, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        IDataReader source = GetNativeBulkReader(reader);
        if (cancellationToken.CanBeCanceled)
        {
            if (bulkCopy.NotifyAfter <= 0)
            {
                bulkCopy.NotifyAfter = CancellationNotifyRows;
            }

            bulkCopy.SqlRowsCopied += (_, args) =>
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    args.Abort = true;
                }
            };
        }

        return Task.Run(() =>
        {
            try
            {
                bulkCopy.WriteToServer(source);
            }
            catch (Exception ex) when (cancellationToken.IsCancellationRequested && ex is not OperationCanceledException)
            {
                throw CreateCallerCancellationException(ex, cancellationToken);
            }
        }, CancellationToken.None);
    }

    private const int CancellationNotifyRows = 5000;

    // Owned readers may present wide decimals and CLR types through SqlServerValueReader; SqlBulkCopy reads the
    // SqlDataReader underneath natively, which copies both unchanged.
    private static IDataReader GetNativeBulkReader(IDataReader reader)
        => reader is DbaDataReader owned && owned.ProviderReader is System.Data.Common.DbDataReader provider && UnwrapValueReader(provider) is SqlDataReader native ? native : reader;

    private static void ConfigureBulkCopy(SqlBulkCopy bulkCopy, DataTable table, string destinationTable, int? batchSize, int? bulkCopyTimeout, SqlServerBulkInsertOptions? options)
    {
        bulkCopy.DestinationTableName = ResolveBulkCopyDestinationTableName(destinationTable, options);
        if (batchSize.HasValue)
        {
            bulkCopy.BatchSize = batchSize.Value;
        }
        bulkCopy.BulkCopyTimeout = bulkCopyTimeout ?? DefaultBulkCopyTimeout;

        var notifyAfter = options?.NotifyAfter;
        var rowsCopiedCallback = options?.RowsCopied;
        if (rowsCopiedCallback != null)
        {
            bulkCopy.NotifyAfter = notifyAfter.GetValueOrDefault(batchSize.GetValueOrDefault(5000));
            bulkCopy.SqlRowsCopied += (_, args) => rowsCopiedCallback(args.RowsCopied);
        }
        else if (notifyAfter.HasValue)
        {
            bulkCopy.NotifyAfter = notifyAfter.Value;
        }

        var columnMappings = options?.ColumnMappings;
        if (columnMappings?.Count > 0)
        {
            var normalizedMappings = new Dictionary<string, string>(GetComparer(columnMappings));
            var destinationColumns = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var mapping in columnMappings)
            {
                normalizedMappings[mapping.Key] = mapping.Value;
            }

            foreach (DataColumn column in table.Columns)
            {
                var destinationColumn = normalizedMappings.TryGetValue(column.ColumnName, out var mappedColumn)
                    ? mappedColumn
                    : column.ColumnName;
                if (!destinationColumns.Add(destinationColumn))
                {
                    throw new ArgumentException($"Column mappings produce duplicate destination column '{destinationColumn}'.", nameof(columnMappings));
                }

                bulkCopy.ColumnMappings.Add(column.ColumnName, destinationColumn);
            }

            return;
        }

        foreach (DataColumn column in table.Columns)
        {
            bulkCopy.ColumnMappings.Add(column.ColumnName, column.ColumnName);
        }
    }


    /// <summary>
    /// Creates a new <see cref="SqlConnection"/> for the supplied connection string.
    /// </summary>
    /// <param name="connectionString">Connection string used to construct the connection.</param>
    /// <returns>An unopened <see cref="SqlConnection"/> instance.</returns>
    /// <remarks>
    /// Every connection the client opens is created here, so an override applies to all of them. The token callback
    /// is the client's, unless the client chose another one for this connection, as monitoring does for a target with
    /// its own connection settings.
    /// </remarks>
    protected virtual SqlConnection CreateConnection(string connectionString)
    {
        var connectionOptions = ConnectionOptions
            ?? throw new InvalidOperationException("ConnectionOptions cannot be null.");
        var accessTokenCallback = t_connectionCallback is { } chosen && ReferenceEquals(chosen.Client, this)
            ? chosen.Callback
            : connectionOptions.AccessTokenCallback;
        if (connectionOptions.CompatibilityProfile == SqlServerCompatibilityProfile.FabricWarehouse)
        {
            FabricWarehouseProfile.ValidateConnectionString(
                connectionString,
                usesAccessTokenCallback: accessTokenCallback != null);
        }

        var connection = connectionOptions.ConnectionFactory == null
            ? new SqlConnection(connectionString)
            : connectionOptions.ConnectionFactory(connectionString)
                ?? throw new InvalidOperationException("The SQL Server connection factory returned null.");

        if (accessTokenCallback != null)
        {
            SetAccessTokenCallback(connection, accessTokenCallback);
        }

        connection.InfoMessage += OnSqlInfoMessage;
        return connection;
    }

    // Keep token-specific SqlClient signatures out of Windows and SQL login connection creation.
    // Windows PowerShell may already have loaded an older SqlClient assembly through dbatools.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void SetAccessTokenCallback(
        SqlConnection connection,
        Func<SqlAuthenticationParameters, CancellationToken, Task<SqlAuthenticationToken>> accessTokenCallback)
        => connection.AccessTokenCallback = accessTokenCallback;

    /// <summary>
    /// Creates a connection through <see cref="CreateConnection(string)"/> that signs in with
    /// <paramref name="accessTokenCallback"/>, or without a token when it is null, whatever callback the client's
    /// options hold.
    /// </summary>
    private protected SqlConnection CreateConnection(
        string connectionString,
        Func<SqlAuthenticationParameters, CancellationToken, Task<SqlAuthenticationToken>>? accessTokenCallback)
    {
        // Creating a connection is synchronous, so the choice holds only for this call on this thread.
        var previous = t_connectionCallback;
        t_connectionCallback = new ConnectionCallbackChoice(this, accessTokenCallback);
        try
        {
            return CreateConnection(connectionString);
        }
        finally
        {
            t_connectionCallback = previous;
        }
    }

    [ThreadStatic]
    private static ConnectionCallbackChoice? t_connectionCallback;

    private sealed class ConnectionCallbackChoice(
        SqlServer client,
        Func<SqlAuthenticationParameters, CancellationToken, Task<SqlAuthenticationToken>>? callback)
    {
        internal SqlServer Client { get; } = client;

        internal Func<SqlAuthenticationParameters, CancellationToken, Task<SqlAuthenticationToken>>? Callback { get; } = callback;
    }

    /// <summary>
    /// Opens the provided <see cref="SqlConnection"/>.
    /// </summary>
    /// <param name="connection">Connection to open.</param>
    protected virtual void OpenConnection(SqlConnection connection) => OpenConnectionWithDiagnostics(connection);

    /// <summary>
    /// Asynchronously opens the provided <see cref="SqlConnection"/>.
    /// </summary>
    /// <param name="connection">Connection to open.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>A task that completes when the connection is open.</returns>
    protected virtual Task OpenConnectionAsync(SqlConnection connection, CancellationToken cancellationToken) => OpenConnectionWithDiagnosticsAsync(connection, cancellationToken);

    /// <summary>
    /// Disposes a SQL Server connection created for the current operation.
    /// </summary>
    protected virtual void DisposeConnection(SqlConnection connection) => connection.Dispose();

    /// <summary>
    /// Asynchronously disposes a SQL Server connection created for the current operation.
    /// </summary>
    protected virtual ValueTask DisposeConnectionAsync(SqlConnection connection)
    {
#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER || NET5_0_OR_GREATER
        return connection.DisposeAsync();
#else
        connection.Dispose();
        return default;
#endif
    }

    internal static void ValidateBulkInsertInputs(DataTable table, string destinationTable, int? batchSize, int? bulkCopyTimeout, SqlServerBulkInsertOptions? options = null)
    {
        if (table == null)
        {
            throw new ArgumentNullException(nameof(table));
        }

        if (string.IsNullOrWhiteSpace(destinationTable))
        {
            throw new ArgumentException("Destination table cannot be null or whitespace.", nameof(destinationTable));
        }

        if (table.Columns.Count == 0)
        {
            throw new ArgumentException("Bulk insert requires at least one column.", nameof(table));
        }

        ValidateBulkInsertSettings(batchSize, bulkCopyTimeout, options);
        ValidateColumnMappings(table, options?.ColumnMappings);
        if (options?.AutoCreateTable == true)
            foreach (DataColumn column in table.Columns) _ = GetSqlServerColumnType(column);
    }

    private static void ValidateColumnMappings(DataTable table, IDictionary<string, string>? columnMappings)
    {
        if (columnMappings == null || columnMappings.Count == 0)
        {
            return;
        }

        foreach (var mapping in columnMappings)
        {
            if (string.IsNullOrWhiteSpace(mapping.Key))
            {
                throw new ArgumentException("Column mapping source cannot be null or whitespace.", nameof(columnMappings));
            }

            if (string.IsNullOrWhiteSpace(mapping.Value))
            {
                throw new ArgumentException("Column mapping destination cannot be null or whitespace.", nameof(columnMappings));
            }

            if (!ContainsColumn(table, mapping.Key, columnMappings))
            {
                throw new ArgumentException($"Column mapping source '{mapping.Key}' does not exist in the source table.", nameof(columnMappings));
            }
        }

        var destinationColumns = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (DataColumn column in table.Columns)
        {
            var destinationColumn = columnMappings.TryGetValue(column.ColumnName, out var mappedColumn)
                ? mappedColumn
                : column.ColumnName;
            if (!destinationColumns.Add(destinationColumn))
            {
                throw new ArgumentException($"Column mappings produce duplicate destination column '{destinationColumn}'.", nameof(columnMappings));
            }
        }
    }

    private static string ResolveBulkCopyDestinationTableName(string destinationTable, SqlServerBulkInsertOptions? options)
        => options?.AutoCreateTable == true
            ? SqlServerDestinationTable.Parse(destinationTable).QuotedFullName
            : destinationTable;

    private static bool ContainsColumn(DataTable table, string columnName, IDictionary<string, string> columnMappings)
    {
        var comparer = GetComparer(columnMappings);
        foreach (DataColumn column in table.Columns)
        {
            if (comparer.Equals(column.ColumnName, columnName))
            {
                return true;
            }
        }

        return false;
    }

    private static IEqualityComparer<string> GetComparer(IDictionary<string, string> source)
        => source is Dictionary<string, string> dictionary
            ? dictionary.Comparer
            : StringComparer.Ordinal;

    internal void ValidateCompatibility(
        string connectionString,
        SqlServerBulkInsertOptions? options)
    {
        if (ConnectionOptions?.CompatibilityProfile != SqlServerCompatibilityProfile.FabricWarehouse)
        {
            return;
        }

        FabricWarehouseProfile.ValidateConnectionString(
            connectionString,
            usesAccessTokenCallback: ConnectionOptions.AccessTokenCallback != null);
        FabricWarehouseProfile.ValidateBulkCopyOptions(options);
    }

}
