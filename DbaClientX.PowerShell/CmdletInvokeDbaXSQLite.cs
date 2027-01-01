
namespace DBAClientX.PowerShell;

/// <summary>Invokes a query against a SQLite database.</summary>
/// <para>Executes SQL statements on a specified SQLite database and returns data in the format you choose.</para>
/// <para>Use -Stream for large results: rows are written as they are read, on Windows PowerShell 5.1 and PowerShell 7.</para>
/// <example>
/// <summary>Run a query and return rows.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Invoke-DbaXSQLite -Database 'app.db' -Query 'SELECT * FROM Users'</code>
/// <para>Executes the query and outputs every row as a PowerShell object.</para>
/// </example>
/// <example>
/// <summary>Stream results from a large query.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Invoke-DbaXSQLite -Database 'app.db' -Query 'SELECT * FROM Logs' -Stream -ReturnType DataRow</code>
/// <para>Streams each row as it is received, which is useful for large result sets.</para>
/// </example>
/// <example>
/// <summary>Query a database without being able to change it.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Invoke-DbaXSQLite -Database 'C:\ProgramData\App\monitoring.db' -Query 'SELECT COUNT(*) AS Probes FROM ProbeResults' -ReadOnly</code>
/// <para>Opens the file with <c>Mode=ReadOnly</c>: statements that write fail and a missing file is never created. Use it to inspect a database that a service owns.</para>
/// </example>
/// <seealso href="https://learn.microsoft.com/dotnet/standard/data/sqlite/">SQLite in .NET</seealso>
/// <seealso href="https://github.com/EvotecIT/DbaClientX">Project documentation</seealso>
[Cmdlet(VerbsLifecycle.Invoke, "DbaXSQLite", DefaultParameterSetName = "Query", SupportsShouldProcess = true)]
[CmdletBinding()]
public sealed class CmdletInvokeDbaXSQLite : AsyncPSCmdlet {
    internal static Func<DBAClientX.SQLite> SQLiteFactory { get; set; } = () => new DBAClientX.SQLite();

    /// <summary>Specifies the path to the SQLite database file.</summary>
    [Parameter(Mandatory = true)]
    [ValidateNotNullOrEmpty]
    public string Database { get; set; } = string.Empty;

    /// <summary>Defines the SQL query to execute.</summary>
    [Parameter(Mandatory = true)]
    [ValidateNotNullOrEmpty]
    public string Query { get; set; } = string.Empty;

    /// <summary>Sets the command timeout in seconds. Specify 0 for no timeout.</summary>
    [Parameter]
    [ValidateRange(0, int.MaxValue)]
    public int QueryTimeout { get; set; }

    /// <summary>Streams results instead of buffering them. DataTable and DataSet results are complete objects and are still read in full.</summary>
    [Parameter]
    public SwitchParameter Stream { get; set; }

    /// <summary>
    /// Opens the database read-only (<c>Mode=ReadOnly</c>). Statements that modify it fail with a SQLite read-only error, and a
    /// missing database file is reported instead of being created. <c>-Database</c> must be a file path or a file-backed
    /// connection string. SQLite may still create <c>-wal</c>/<c>-shm</c> files next to a WAL database, and statements such
    /// as <c>VACUUM INTO</c> can write other files.
    /// </summary>
    [Parameter]
    public SwitchParameter ReadOnly { get; set; }

    /// <summary>Selects the format of returned data. Defaults to PSObject so an ordinary PowerShell query emits every row.</summary>
    [Parameter]
    [Alias("As")]
    public ReturnType ReturnType { get; set; } = ReturnType.PSObject;

    /// <summary>Provides additional query parameters.</summary>
    [Parameter]
    public Hashtable? Parameters { get; set; }

    private ActionPreference ErrorAction;

    /// <summary>
    /// Initializes cmdlet state before pipeline execution begins.
    /// </summary>
    protected override Task BeginProcessingAsync() {
        ErrorAction = this.ResolveErrorAction();
        return Task.CompletedTask;
    }

    /// <summary>
    /// Processes input and performs the cmdlet's primary work.
    /// </summary>
    protected override async Task ProcessRecordAsync() {
        await Task.Yield();
        using var sqlite = SQLiteFactory();
        sqlite.ReturnType = ReturnType;
        PowerShellHelpers.ApplyQueryTimeout(sqlite, QueryTimeout, MyInvocation.BoundParameters.ContainsKey(nameof(QueryTimeout)));
        if (!ShouldProcess(DbaXProviderHelpers.GetSafeSQLiteTarget(Database), "Execute SQLite query")) {
            return;
        }
        var connectionString = ReadOnly.IsPresent
            ? DbaXProviderHelpers.GetSQLiteConnectionString(Database)
            : DBAClientX.SQLite.BuildConnectionString(Database);
        if (!PowerShellHelpers.TryValidateConnection(this, "sqlite", connectionString, ErrorAction))
        {
            return;
        }
        if (ReadOnly.IsPresent)
        {
            try
            {
                DbaXProviderHelpers.GetSQLiteDatabasePath(Database, "Invoke-DbaXSQLite -ReadOnly");
                connectionString = DbaXProviderHelpers.GetSQLiteReadOnlyConnectionString(Database);
            }
            catch (PSArgumentException ex)
            {
                if (ErrorAction == ActionPreference.Stop) throw;
                WriteWarning(ex.Message);
                return;
            }
        }
        try {
            var parameters = PowerShellHelpers.ToDictionaryOrNull(Parameters);
#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER
            if (Stream.IsPresent && DbaXResultWriter.StreamsRows(ReturnType)) {
                var enumerable = ReadOnly.IsPresent
                    ? sqlite.QueryStreamWithConnectionStringAsync(connectionString, Query, parameters, cancellationToken: CancelToken)
                    : sqlite.QueryStreamAsync(Database, Query, parameters, cancellationToken: CancelToken);
                await DbaXResultWriter.WriteRowsAsync(enumerable, ReturnType, WriteObject).ConfigureAwait(false);
                return;
            }
#else
            if (Stream.IsPresent) {
                await DbaXReaderStream.WriteAsync(
                    () => ReadOnly.IsPresent
                        ? sqlite.QueryReaderWithConnectionStringAsync(connectionString, Query, parameters, cancellationToken: CancelToken)
                        : sqlite.QueryReaderAsync(Database, Query, parameters, cancellationToken: CancelToken),
                    ReturnType, WriteObjectAndWait, CancelToken).ConfigureAwait(false);
                return;
            }
#endif
            var result = ReadOnly.IsPresent
                ? await sqlite.QueryWithConnectionStringAsync(connectionString, Query, parameters, cancellationToken: CancelToken).ConfigureAwait(false)
                : await sqlite.QueryAsync(Database, Query, parameters, cancellationToken: CancelToken).ConfigureAwait(false);
            if (result != null) {
                if (ReturnType == ReturnType.PSObject) {
                    foreach (DataRow row in ((DataTable)result).Rows) {
                        WriteObject(PSObjectConverter.DataRowToPSObject(row));
                    }
                } else if (ReturnType == ReturnType.DataRow) {
                    WriteObject(result, true);
                } else {
                    WriteObject(result);
                }
            }
        } catch (Exception ex) when (ex is not PipelineStoppedException) {
            PowerShellHelpers.ReportExecutionError(this, ex, ErrorAction, "InvokeDbaXSQLite", DbaXProviderHelpers.GetSafeSQLiteTarget(Database), Query);
        }
    }

}
