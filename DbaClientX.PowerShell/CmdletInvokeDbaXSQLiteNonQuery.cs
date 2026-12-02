namespace DBAClientX.PowerShell;

/// <summary>Executes a SQL command against a SQLite database and returns the number of affected rows.</summary>
/// <para>Use it for INSERT, UPDATE, DELETE and schema changes; the database file is created when it does not exist.</para>
/// <example>
/// <summary>Create a table and add a row.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Invoke-DbaXSQLiteNonQuery -Database 'C:\Data\app.db' -Query 'CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, name TEXT)'
/// Invoke-DbaXSQLiteNonQuery -Database 'C:\Data\app.db' -Query 'INSERT INTO users (name) VALUES (@name)' -Parameters @{ name = 'Ada' }</code>
/// <para>Returns 0 for the CREATE TABLE statement and 1 for the inserted row.</para>
/// </example>
[Cmdlet(VerbsLifecycle.Invoke, "DbaXSQLiteNonQuery", SupportsShouldProcess = true)]
[CmdletBinding()]
[OutputType(typeof(int))]
public sealed class CmdletInvokeDbaXSQLiteNonQuery : AsyncPSCmdlet {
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
        if (!ShouldProcess(DbaXProviderHelpers.GetSafeSQLiteTarget(Database), "Execute SQLite non-query")) {
            return;
        }
        if (!PowerShellHelpers.TryValidateConnection(this, "sqlite", DBAClientX.SQLite.BuildConnectionString(Database), ErrorAction))
        {
            return;
        }
        try {
            var parameters = PowerShellHelpers.ToDictionaryOrNull(Parameters);
            WriteObject(await sqlite.ExecuteNonQueryAsync(Database, Query, parameters, cancellationToken: CancelToken).ConfigureAwait(false));
        } catch (Exception ex) {
            PowerShellHelpers.ReportExecutionError(this, ex, ErrorAction, "InvokeDbaXSQLiteNonQuery", DbaXProviderHelpers.GetSafeSQLiteTarget(Database), Query);
        }
    }
}
