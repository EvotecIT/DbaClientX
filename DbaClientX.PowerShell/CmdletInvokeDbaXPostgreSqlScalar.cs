namespace DBAClientX.PowerShell;

/// <summary>Executes a scalar SQL query against PostgreSQL.</summary>
/// <para>Runs a SQL statement and returns the first column of the first row, shaped by <see cref="ReturnType"/>.</para>
/// <example>
/// <summary>Count active users.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>$credential = Get-Credential 'app_reader'
/// Invoke-DbaXPostgreSqlScalar -Server 'pg01' -Database 'app' -Credential $credential -Query @'
/// SELECT COUNT(*)
/// FROM users
/// WHERE is_active;
/// '@ -ReturnType PSObject</code>
/// <para>Returns an object whose Value property holds the number of active users.</para>
/// </example>
[Cmdlet(VerbsLifecycle.Invoke, "DbaXPostgreSqlScalar", SupportsShouldProcess = true)]
[OutputType(typeof(System.Data.DataRow), typeof(System.Data.DataTable), typeof(System.Data.DataSet), typeof(PSObject))]
[CmdletBinding()]
public sealed class CmdletInvokeDbaXPostgreSqlScalar : AsyncPSCmdlet {
    internal static Func<DBAClientX.PostgreSql> PostgreSqlFactory { get; set; } = () => new DBAClientX.PostgreSql();
    internal static ScriptBlock? ScalarOverride { get; set; }

    /// <summary>Specifies the PostgreSQL server.</summary>
    [Parameter(Mandatory = true)]
    [Alias("DBServer", "SqlInstance", "Instance")]
    [ValidateNotNullOrEmpty]
    public string Server { get; set; } = string.Empty;

    /// <summary>Defines the target database.</summary>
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

    /// <summary>User name for authentication.</summary>
    [Parameter]
    public string Username { get; set; } = string.Empty;

    /// <summary>Password for authentication.</summary>
    [Parameter]
    public string Password { get; set; } = string.Empty;

    /// <summary>Credential for authentication.</summary>
    [Parameter]
    [Alias("SqlCredential")]
    [Credential]
    public PSCredential? Credential { get; set; }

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
        using var postgreSql = PowerShellHelpers.WriteProviderMessagesToVerbose(PostgreSqlFactory(), WriteVerbose);
        PowerShellHelpers.ApplyQueryTimeout(postgreSql, QueryTimeout, MyInvocation.BoundParameters.ContainsKey(nameof(QueryTimeout)));
        if (!ShouldProcess($"{Server}/{Database}", "Execute PostgreSQL scalar query")) {
            return;
        }
        var (resolvedUsername, resolvedPassword) = PowerShellHelpers.ResolveExplicitCredential(Username, Password, Credential, "PostgreSQL");
        var connectionString = DBAClientX.PostgreSql.BuildConnectionString(Server, Database, resolvedUsername, resolvedPassword);
        if (!PowerShellHelpers.TryValidateConnection(this, "postgresql", connectionString, ErrorAction))
        {
            return;
        }
        try {
            var parameters = PowerShellHelpers.ToDictionaryOrNull(Parameters);
            var result = ScalarOverride is not null
                ? await PowerShellHelpers.InvokeOverrideAsync<object?>(ScalarOverride, this, parameters, resolvedUsername, resolvedPassword).ConfigureAwait(false)
                : await postgreSql.ExecuteScalarAsync(connectionString, Query, parameters, cancellationToken: CancelToken).ConfigureAwait(false);
            DbaXScalarWriter.Write(result, ReturnType, WriteObject);
        } catch (Exception ex) {
            PowerShellHelpers.ReportExecutionError(this, ex, ErrorAction, "InvokeDbaXPostgreSqlScalar", Database, Query);
        }
    }
}
