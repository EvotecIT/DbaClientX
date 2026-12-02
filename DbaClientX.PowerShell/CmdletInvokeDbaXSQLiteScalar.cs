namespace DBAClientX.PowerShell;

/// <summary>Executes a scalar SQL query against a SQLite database.</summary>
/// <para>Runs a SQL statement and returns the first column of the first row, shaped by <see cref="ReturnType"/>.</para>
/// <example>
/// <summary>Count rows in a table.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>(Invoke-DbaXSQLiteScalar -Database 'C:\Data\app.db' -Query 'SELECT COUNT(*) FROM users' -ReturnType PSObject).Value</code>
/// <para>Returns the number of rows in the users table.</para>
/// </example>
[Cmdlet(VerbsLifecycle.Invoke, "DbaXSQLiteScalar", SupportsShouldProcess = true)]
[OutputType(typeof(System.Data.DataRow), typeof(System.Data.DataTable), typeof(System.Data.DataSet), typeof(PSObject))]
[CmdletBinding()]
public sealed class CmdletInvokeDbaXSQLiteScalar : AsyncPSCmdlet {
    internal static Func<DBAClientX.SQLite> SQLiteFactory { get; set; } = () => new DBAClientX.SQLite();

    /// <summary>Path to the SQLite database file.</summary>
    [Parameter(Mandatory = true)]
    [ValidateNotNullOrEmpty]
    public string Database { get; set; } = string.Empty;

    /// <summary>The SQL command to execute.</summary>
    [Parameter(Mandatory = true)]
    [ValidateNotNullOrEmpty]
    public string Query { get; set; } = string.Empty;

    /// <summary>Sets the command timeout in seconds. Specify 0 for no timeout.</summary>
    [Parameter]
    [ValidateRange(0, int.MaxValue)]
    public int QueryTimeout { get; set; }

    /// <summary>Selects the format of the returned value. Defaults to DataRow.</summary>
    [Parameter]
    [Alias("As")]
    public ReturnType ReturnType { get; set; } = ReturnType.DataRow;

    /// <summary>Provides parameters for the SQL command.</summary>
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
        using var sqlite = SQLiteFactory();
        PowerShellHelpers.ApplyQueryTimeout(sqlite, QueryTimeout, MyInvocation.BoundParameters.ContainsKey(nameof(QueryTimeout)));
        if (!ShouldProcess(DbaXProviderHelpers.GetSafeSQLiteTarget(Database), "Execute SQLite scalar query")) {
            return;
        }
        if (!PowerShellHelpers.TryValidateConnection(this, "sqlite", DBAClientX.SQLite.BuildConnectionString(Database), ErrorAction))
        {
            return;
        }
        try {
            var parameters = PowerShellHelpers.ToDictionaryOrNull(Parameters);
            var result = await sqlite.ExecuteScalarAsync(Database, Query, parameters, cancellationToken: CancelToken).ConfigureAwait(false);
            DbaXScalarWriter.Write(result, ReturnType, WriteObject);
        } catch (Exception ex) {
            PowerShellHelpers.ReportExecutionError(this, ex, ErrorAction, "InvokeDbaXSQLiteScalar", DbaXProviderHelpers.GetSafeSQLiteTarget(Database), Query);
        }
    }
}
