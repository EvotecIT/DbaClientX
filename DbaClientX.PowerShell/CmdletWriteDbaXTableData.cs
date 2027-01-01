using System.Data;
using System.Management.Automation;
using DBAClientX.DataMovement;

namespace DBAClientX.PowerShell;

/// <summary>Writes tabular pipeline input to a database table using provider-native bulk insert APIs.</summary>
/// <para>Accepts a DataTable, DataView, IDataReader, DataRow pipeline, or regular PowerShell objects and routes the resulting table to the selected DbaClientX provider.</para>
/// <example>
/// <summary>Write an Excel-imported DataTable to SQL Server.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Import-OfficeExcel .\Data.xlsx -As DataTable | Write-DbaXTableData -Provider SqlServer -ConnectionString 'Server=.;Database=App;Encrypt=True;TrustServerCertificate=True;Integrated Security=True' -DestinationTable dbo.Import</code>
/// <para>Loads the workbook rows as a DataTable and sends them through the SQL Server bulk-copy provider.</para>
/// </example>
/// <example>
/// <summary>Create a SQL Server staging table from incoming columns.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>$rows | Write-DbaXTableData -Provider SqlServer -ConnectionString 'Server=.;Database=App;Encrypt=True;TrustServerCertificate=True;Integrated Security=True' -DestinationTable staging.Import -AutoCreateTable -TableLock</code>
/// <para>Creates the destination schema and table when needed, then writes the rows through SQL Server bulk copy.</para>
/// </example>
/// <example>
/// <summary>Write object pipeline data to PostgreSQL.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>$rows | Write-DbaXTableData -Provider PostgreSql -ConnectionString 'Host=localhost;Database=app;Username=user;Password=secret;SslMode=Require' -DestinationTable public.import_data -BatchSize 5000</code>
/// <para>Converts the objects to a DataTable and writes them with the PostgreSQL COPY-backed provider.</para>
/// </example>
[Cmdlet(VerbsCommunications.Write, "DbaXTableData", SupportsShouldProcess = true)]
[CmdletBinding()]
public sealed partial class CmdletWriteDbaXTableData : PSCmdlet
{
    internal static ScriptBlock? BulkInsertOverride { get; set; }

    internal static Func<DBAClientX.SqlServer> SqlServerFactory { get; set; } = () => new DBAClientX.SqlServer();

    private readonly List<object?> _input = new();
    private readonly PowerShellRowSnapshot _snapshot = new();
    private ActionPreference _errorAction;

    /// <summary>Database provider that should receive the bulk insert.</summary>
    [Parameter(Mandatory = true)]
    public DbaXBulkProvider Provider { get; set; }

    /// <summary>Provider connection string used for the bulk insert.</summary>
    [Parameter(Mandatory = true)]
    [ValidateNotNullOrEmpty]
    public string ConnectionString { get; set; } = string.Empty;

    /// <summary>Destination table name. Include schema or owner when required by the provider.</summary>
    [Parameter(Mandatory = true)]
    [ValidateNotNullOrEmpty]
    public string DestinationTable { get; set; } = string.Empty;

    /// <summary>Tabular input to write. Accepts DataTable, DataView, IDataReader, DataRow, hashtable, and object pipeline input.</summary>
    [Parameter(ValueFromPipeline = true, Mandatory = true)]
    [AllowNull]
    public object? InputObject { get; set; }

    /// <summary>Optional number of rows per provider bulk batch.</summary>
    [Parameter]
    public int? BatchSize { get; set; }

    /// <summary>Limits each input batch to this many rows. Omit to discover columns across all input.</summary>
    /// <para>Accepts individual objects, dictionaries, scalars, DataRow and DataRowView values. Pipe collections as individual rows; DataTable, DataView, IDataReader and nested enumerable inputs are not accepted in this mode. The first batch establishes column names and types; later batches must match. Completed batches can remain committed if a later batch or the upstream pipeline fails. This bounds retained row count, not total bytes or provider buffers.</para>
    [Parameter]
    [ValidateRange(1, int.MaxValue)]
    public int? InputBatchSize { get; set; }

    /// <summary>Optional provider bulk-copy timeout in seconds. When omitted, or 0, the copy runs until it completes. SQLite does not support this option.</summary>
    [Parameter]
    public int? BulkCopyTimeout { get; set; }

    /// <summary>SQL Server-only mapping from source column names to destination column names.</summary>
    [Parameter]
    public Hashtable? ColumnMap { get; set; }

    /// <summary>SQL Server-only option to acquire a bulk update lock for the duration of the copy.</summary>
    [Parameter]
    public SwitchParameter TableLock { get; set; }

    /// <summary>SQL Server-only option to check destination constraints during the copy.</summary>
    [Parameter]
    public SwitchParameter CheckConstraints { get; set; }

    /// <summary>SQL Server-only option to fire insert triggers during the copy.</summary>
    [Parameter]
    public SwitchParameter FireTriggers { get; set; }

    /// <summary>SQL Server-only option to preserve identity values from the source data.</summary>
    [Parameter]
    public SwitchParameter KeepIdentity { get; set; }

    /// <summary>
    /// Kept for scripts written against earlier versions and dbatools: SQL Server writes keep NULL values by default.
    /// Cannot be combined with UseColumnDefaultsForNulls.
    /// </summary>
    [Parameter]
    public SwitchParameter KeepNulls { get; set; }

    /// <summary>
    /// SQL Server destination option to let SQL Server replace NULL source values with the destination column defaults,
    /// which is what SqlBulkCopy does without KeepNulls. By default NULL values are kept.
    /// </summary>
    [Parameter]
    public SwitchParameter UseColumnDefaultsForNulls { get; set; }

    /// <summary>SQL Server-only option to create the destination schema and table when they do not already exist.</summary>
    [Parameter]
    public SwitchParameter AutoCreateTable { get; set; }

    /// <summary>
    /// Deletes every row of the destination table before the first row is written, as Copy-DbaXTableData
    /// -ClearDestination does. A destination that AutoCreateTable will create may be missing. The delete and the write
    /// are one transaction, so a failed write leaves the previous rows in place; with InputBatchSize that covers the
    /// first batch only. Oracle bulk copy cannot take part in a transaction: there the delete is committed first, and a
    /// failed write leaves the table empty or partly filled. Without input rows nothing is deleted.
    /// </summary>
    [Parameter]
    public SwitchParameter ClearDestination { get; set; }

    /// <summary>SQL Server-only number of rows copied between progress updates.</summary>
    [Parameter]
    public int? NotifyAfter { get; set; }

    /// <summary>Writes a small result object with provider, destination table, and row count. For SQLite the count leaves out rows that a conflict rule skipped.</summary>
    [Parameter]
    public SwitchParameter PassThru { get; set; }

    /// <inheritdoc />
    protected override void BeginProcessing()
    {
        _errorAction = this.ResolveErrorAction();
        if (InputBatchSize.HasValue)
        {
            ValidateOptions();
            _skipInputBatches = !ShouldProcess(DestinationTable, $"Bulk write input batches using {Provider}") ||
                !TryValidateProviderConnection(GetProviderAlias(Provider)) ||
                (Provider == DbaXBulkProvider.MySql &&
                 !PowerShellHelpers.TryRequireMySqlBulkCopyLocalInfile(this, ConnectionString, _errorAction));
        }
    }

    /// <inheritdoc />
    protected override void ProcessRecord()
    {
        if (InputBatchSize.HasValue)
        {
            ProcessInputBatchRow();
            return;
        }
        _input.Add(_snapshot.Take(InputObject));
    }

    /// <inheritdoc />
    protected override void EndProcessing()
    {
        if (InputBatchSize.HasValue)
        {
            CompleteInputBatches();
            return;
        }
        try
        {
            ValidateOptions();

            if (_input.Count == 0)
            {
                if (PassThru.IsPresent)
                {
                    WriteObject(new PSObject(new
                    {
                        Provider,
                        DestinationTable,
                        Rows = 0
                    }));
                }

                return;
            }

            if (!ShouldProcess(DestinationTable, $"Bulk write input using {Provider}"))
            {
                return;
            }

            if (TryWriteSqlServerReaderInput())
            {
                return;
            }

            var table = PowerShellDataTableConverter.ToDataTable(_input, DestinationTable);
            if (table.Rows.Count == 0 && !ShouldWriteSchemaOnlyTable())
            {
                if (PassThru.IsPresent)
                {
                    WriteObject(new PSObject(new
                    {
                        Provider,
                        DestinationTable,
                        Rows = 0
                    }));
                }

                return;
            }

            var providerAlias = GetProviderAlias(Provider);
            if (!TryValidateProviderConnection(providerAlias))
            {
                return;
            }

            if (Provider == DbaXBulkProvider.MySql &&
                !PowerShellHelpers.TryRequireMySqlBulkCopyLocalInfile(this, ConnectionString, _errorAction))
            {
                return;
            }

            var startedAt = DateTimeOffset.UtcNow;
            var timer = System.Diagnostics.Stopwatch.StartNew();
            var rows = table.Rows.Count;
            var bulkTable = PrepareProviderBulkTable(table);
            using var disposableBulkTable = ReferenceEquals(bulkTable, table) ? null : bulkTable;
            if (BulkInsertOverride != null)
            {
                BulkInsertOverride.InvokeWithContext(
                    functionsToDefine: null,
                    variablesToDefine: null,
                    args: new object?[] { this, bulkTable, BuildSqlServerOptions(bulkTable) });
            }
            else
            {
                rows = InvokeProviderBulkInsert(bulkTable);
            }

            timer.Stop();

            CompleteProgressIfNeeded();

            if (PassThru.IsPresent)
            {
                WriteObject(new PSObject(new
                {
                    Provider,
                    DestinationTable,
                    Rows = rows,
                    StartedAt = startedAt,
                    CompletedAt = DateTimeOffset.UtcNow,
                    ElapsedMilliseconds = Math.Round(timer.Elapsed.TotalMilliseconds, 2)
                }));
            }
        }
        catch (Exception ex)
        {
            PowerShellHelpers.ReportExecutionError(this, ex, _errorAction, "WriteDbaXTableData", DestinationTable);
        }
    }

    private bool ShouldWriteSchemaOnlyTable()
        => Provider == DbaXBulkProvider.SqlServer && AutoCreateTable.IsPresent;

    private bool TryWriteSqlServerReaderInput()
    {
        if (Provider != DbaXBulkProvider.SqlServer || _input.Count != 1)
        {
            return false;
        }

        if (!TryGetSingleSqlServerReader(out var reader))
        {
            return false;
        }

        if (!TryValidateProviderConnection("sqlserver"))
        {
            return true;
        }

        var startedAt = DateTimeOffset.UtcNow;
        var timer = System.Diagnostics.Stopwatch.StartNew();
        CountingDataReader? countingReader = PassThru.IsPresent ? new CountingDataReader(reader) : null;
        var bulkReader = (IDataReader?)countingReader ?? reader;
        var sqlServerOptions = BuildSqlServerOptions(totalRows: null);
        if (BulkInsertOverride != null)
        {
            BulkInsertOverride.InvokeWithContext(
                functionsToDefine: null,
                variablesToDefine: null,
                args: new object?[] { this, bulkReader, sqlServerOptions });
        }
        else
        {
            var hasRows = !ClearDestination.IsPresent || HasRows(reader, ref bulkReader);
            WriteToSqlServer(hasRows, (sqlServer, useTransaction) =>
                sqlServer.BulkInsert(ConnectionString, bulkReader, DestinationTable, sqlServerOptions, useTransaction, BatchSize, BulkCopyTimeout));
        }

        timer.Stop();

        CompleteProgressIfNeeded();

        if (PassThru.IsPresent)
        {
            WriteObject(new PSObject(new
            {
                Provider,
                DestinationTable,
                Rows = countingReader!.RowsRead,
                StartedAt = startedAt,
                CompletedAt = DateTimeOffset.UtcNow,
                ElapsedMilliseconds = Math.Round(timer.Elapsed.TotalMilliseconds, 2)
            }));
        }

        return true;
    }

    // HasRows leaves the reader alone, so SQL Server sources keep their native path. Other readers give up their first
    // row to the wrapper, which returns it again on the first read.
    private static bool HasRows(IDataReader reader, ref IDataReader bulkReader)
    {
        if (reader is System.Data.Common.DbDataReader dbReader)
        {
            try
            {
                return dbReader.HasRows;
            }
            catch (NotSupportedException)
            {
                // A reader lease around a plain IDataReader cannot tell.
            }
        }

        var peekingReader = bulkReader as CountingDataReader ?? new CountingDataReader(reader);
        bulkReader = peekingReader;
        return peekingReader.HasRow();
    }

    private bool TryGetSingleSqlServerReader(out IDataReader reader)
    {
        reader = null!;
        var candidate = PowerShellDataTableConverter.UnwrapInput(_input[0]);
        if (candidate is object?[] { Length: 1 } singleItemArray &&
            PowerShellDataTableConverter.UnwrapInput(singleItemArray[0]) is IDataReader wrappedReader)
        {
            reader = wrappedReader;
            return true;
        }

        return false;
    }

    private void ValidateOptions()
    {
        if (BatchSize.HasValue && BatchSize.Value <= 0)
        {
            throw new PSArgumentException("BatchSize must be greater than zero.", nameof(BatchSize));
        }

        if (BulkCopyTimeout.HasValue && BulkCopyTimeout.Value < 0)
        {
            throw new PSArgumentException("BulkCopyTimeout cannot be negative.", nameof(BulkCopyTimeout));
        }

        if (Provider == DbaXBulkProvider.SQLite && BulkCopyTimeout.HasValue)
        {
            throw new PSArgumentException("SQLite bulk inserts do not support BulkCopyTimeout.", nameof(BulkCopyTimeout));
        }

        if (NotifyAfter.HasValue && NotifyAfter.Value <= 0)
        {
            throw new PSArgumentException("NotifyAfter must be greater than zero.", nameof(NotifyAfter));
        }

        if (KeepNulls.IsPresent && UseColumnDefaultsForNulls.IsPresent)
        {
            throw new PSArgumentException("KeepNulls cannot be combined with UseColumnDefaultsForNulls.", nameof(UseColumnDefaultsForNulls));
        }

        if (Provider != DbaXBulkProvider.SqlServer && HasSqlServerOnlyOptions())
        {
            throw new PSArgumentException("ColumnMap, TableLock, CheckConstraints, FireTriggers, KeepIdentity, KeepNulls, UseColumnDefaultsForNulls, AutoCreateTable, and NotifyAfter are only supported for the SqlServer provider.");
        }
    }

    /// <summary>Writes the table and returns how many rows were written.</summary>
    /// <remarks>
    /// The first write of a run with ClearDestination empties the table in the transaction of that write, so a failed
    /// write keeps the previous rows. Oracle bulk copy commits on its own and cannot take part in a transaction.
    /// </remarks>
    private int InvokeProviderBulkInsert(DataTable table)
    {
        var rows = table.Rows.Count;
        switch (Provider)
        {
            case DbaXBulkProvider.SqlServer:
                var sqlServerOptions = BuildSqlServerOptions(table);
                WriteToSqlServer(rows > 0, (sqlServer, useTransaction) =>
                    sqlServer.BulkInsert(ConnectionString, table, DestinationTable, sqlServerOptions, useTransaction, BatchSize, BulkCopyTimeout));
                break;
            case DbaXBulkProvider.PostgreSql:
                using (var postgreSql = new DBAClientX.PostgreSql())
                {
                    var clearStatement = TakeClearStatement(postgreSql);
                    if (clearStatement != null)
                    {
                        postgreSql.BeginTransactionAsync(ConnectionString).GetAwaiter().GetResult();
                        postgreSql.ExecuteNonQuery(ConnectionString, clearStatement, useTransaction: true);
                    }

                    postgreSql.BulkInsert(
                        ConnectionString,
                        table,
                        DbaPostgreSqlBulkCopyNormalizer.NormalizeDestinationTableName(DestinationTable),
                        useTransaction: clearStatement != null,
                        batchSize: BatchSize,
                        bulkCopyTimeout: BulkCopyTimeout);
                    if (clearStatement != null)
                    {
                        postgreSql.Commit();
                    }
                }
                break;
            case DbaXBulkProvider.MySql:
                using (var mySql = new DBAClientX.MySql())
                {
                    mySql.BulkInsertCore(ConnectionString, table, DestinationTable, useTransaction: false, BatchSize, BulkCopyTimeout, TakeClearStatement(mySql));
                }
                break;
            case DbaXBulkProvider.Oracle:
                using (var oracle = new DBAClientX.Oracle())
                {
                    var clearStatement = TakeClearStatement(oracle);
                    if (clearStatement != null)
                    {
                        oracle.ExecuteNonQuery(ConnectionString, clearStatement);
                    }

                    oracle.BulkInsert(ConnectionString, table, DestinationTable, batchSize: BatchSize, bulkCopyTimeout: BulkCopyTimeout);
                }
                break;
            case DbaXBulkProvider.SQLite:
                using (var sqlite = new DBAClientX.SQLite())
                {
                    rows = sqlite.BulkInsertCore(ConnectionString, table, DestinationTable, useTransaction: false, BatchSize, useConnectionString: true, TakeClearStatement(sqlite));
                }
                break;
            default:
                throw new PSArgumentException($"Provider '{Provider}' is not supported.", nameof(Provider));
        }

        return rows;
    }

    private void WriteToSqlServer(bool hasRows, Action<DBAClientX.SqlServer, bool> write)
    {
        // Disposing the client rolls back a transaction that was not committed.
        using var sqlServer = SqlServerFactory();
        // A write that only creates the table must not delete rows.
        var clearStatement = hasRows ? TakeClearStatement(sqlServer) : null;
        if (clearStatement == null)
        {
            write(sqlServer, false);
            return;
        }

        sqlServer.BeginTransaction(ConnectionString, IsolationLevel.ReadCommitted);
        sqlServer.ExecuteNonQuery(ConnectionString, clearStatement, useTransaction: true);
        write(sqlServer, true);
        sqlServer.Commit();
    }

    private static string GetProviderAlias(DbaXBulkProvider provider)
        => DbaXProviderHelpers.GetAlias(provider.ToString(), nameof(provider));

    private bool _clearStatementTaken;

    // Returns the statement for the first write of the run only, built by the same provider adapters Copy-DbaXTableData uses.
    private string? TakeClearStatement(DatabaseClientBase client)
    {
        if (!ClearDestination.IsPresent || _clearStatementTaken)
        {
            return null;
        }

        _clearStatementTaken = true;
        var options = new DbaProviderTableCopyAdapterOptions { ConnectionString = ConnectionString };
        // Emptying a large table takes longer than an ordinary command.
        client.CommandTimeout = options.CommandTimeout;
        DbaProviderTableCopyAdapterBase adapter;
        switch (Provider)
        {
            case DbaXBulkProvider.SqlServer:
                options.Provider = DbaTableCopyProvider.SqlServer;
                adapter = new SqlServerTableCopyAdapter(options);
                break;
            case DbaXBulkProvider.PostgreSql:
                options.Provider = DbaTableCopyProvider.PostgreSql;
                adapter = new PostgreSqlTableCopyAdapter(options);
                break;
            case DbaXBulkProvider.MySql:
                options.Provider = DbaTableCopyProvider.MySql;
                adapter = new MySqlTableCopyAdapter(options);
                break;
            case DbaXBulkProvider.Oracle:
                options.Provider = DbaTableCopyProvider.Oracle;
                adapter = new OracleTableCopyAdapter(options);
                break;
            case DbaXBulkProvider.SQLite:
                options.Provider = DbaTableCopyProvider.SQLite;
                adapter = new SQLiteTableCopyAdapter(options);
                break;
            default:
                throw new PSArgumentException($"Provider '{Provider}' is not supported.", nameof(Provider));
        }

        return adapter.BuildClearStatement(DestinationTable, allowMissing: AutoCreateTable.IsPresent);
    }

    private DataTable PrepareProviderBulkTable(DataTable table)
        => Provider == DbaXBulkProvider.PostgreSql
            ? DbaPostgreSqlBulkCopyNormalizer.NormalizePage(table, DestinationTable)
            : table;

    private SqlServerBulkInsertOptions? BuildSqlServerOptions(DataTable table)
        => BuildSqlServerOptions(table.Rows.Count);

    private SqlServerBulkInsertOptions? BuildSqlServerOptions(int? totalRows)
    {
        if (Provider != DbaXBulkProvider.SqlServer || !HasSqlServerOnlyOptions())
        {
            return null;
        }

        return SqlServerBulkInsertOptionFactory.Create(
            TableLock.IsPresent,
            CheckConstraints.IsPresent,
            FireTriggers.IsPresent,
            KeepIdentity.IsPresent,
            KeepNulls.IsPresent,
            AutoCreateTable.IsPresent,
            ConvertColumnMap(),
            UseColumnDefaultsForNulls.IsPresent,
            NotifyAfter,
            NotifyAfter.HasValue ? rowsCopied => WriteRowsCopiedProgress(totalRows, rowsCopied) : null);
    }

    private bool TryValidateProviderConnection(string providerAlias)
        => PowerShellHelpers.TryValidateConnection(
            this,
            providerAlias,
            ConnectionString,
            _errorAction,
            allowedUnsupportedOptions: Provider == DbaXBulkProvider.MySql ? PowerShellHelpers.MySqlBulkCopyAllowedUnsupportedOptions : null);

    private bool HasSqlServerOnlyOptions()
        => ColumnMap is { Count: > 0 } ||
           TableLock.IsPresent ||
           CheckConstraints.IsPresent ||
           FireTriggers.IsPresent ||
           KeepIdentity.IsPresent ||
           KeepNulls.IsPresent ||
           UseColumnDefaultsForNulls.IsPresent ||
           AutoCreateTable.IsPresent ||
           NotifyAfter.HasValue;

    private Dictionary<string, string>? ConvertColumnMap()
    {
        if (ColumnMap is not { Count: > 0 })
        {
            return null;
        }

        var mappings = new Dictionary<string, string>(PowerShellHelpers.GetHashtableComparer(ColumnMap));
        foreach (DictionaryEntry entry in ColumnMap)
        {
            var source = entry.Key?.ToString();
            var destination = entry.Value?.ToString();
            if (string.IsNullOrWhiteSpace(source))
            {
                throw new PSArgumentException("ColumnMap source column names cannot be null or whitespace.", nameof(ColumnMap));
            }

            if (string.IsNullOrWhiteSpace(destination))
            {
                throw new PSArgumentException("ColumnMap destination column names cannot be null or whitespace.", nameof(ColumnMap));
            }

            mappings[source!] = destination!;
        }

        return mappings;
    }

    private void WriteRowsCopiedProgress(int? totalRows, long rowsCopied)
    {
        if (InputBatchSize.HasValue)
        {
            rowsCopied += _inputRowsWritten;
            totalRows = null;
        }
        var percentComplete = totalRows.GetValueOrDefault() > 0
            ? Math.Min(100, (int)Math.Round(rowsCopied * 100d / totalRows.GetValueOrDefault()))
            : -1;
        var progress = new ProgressRecord(1, $"Writing {DestinationTable}", $"{rowsCopied} row(s) copied")
        {
            PercentComplete = percentComplete
        };

        WriteProgress(progress);
    }

    private void CompleteProgressIfNeeded()
    {
        if (!NotifyAfter.HasValue)
        {
            return;
        }

        WriteProgress(new ProgressRecord(1, $"Writing {DestinationTable}", "Complete")
        {
            RecordType = ProgressRecordType.Completed
        });
    }
}
