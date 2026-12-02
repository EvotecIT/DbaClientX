namespace DBAClientX.PowerShell;

/// <summary>Executes a scalar SQL query against MySQL.</summary>
/// <para>Runs a SQL statement and returns a single value. Supports asynchronous execution and type conversion via <see cref="ReturnType"/>.</para>
/// <example>
/// <summary>Get a single value.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>$credential = Get-Credential 'app_reader'
/// Invoke-DbaXMySqlScalar -Server 'mysql01' -Database 'app' -Credential $credential -Query @'
/// SELECT COUNT(*)
/// FROM users
/// WHERE is_active = 1;
/// '@</code>
/// <para>Returns the number of users.</para>
/// </example>
[Cmdlet(VerbsLifecycle.Invoke, "DbaXMySqlScalar", SupportsShouldProcess = true)]
[CmdletBinding()]
public sealed class CmdletInvokeDbaXMySqlScalar : AsyncPSCmdlet {
    internal static Func<DBAClientX.MySql> MySqlFactory { get; set; } = () => new DBAClientX.MySql();
    internal static ScriptBlock? ScalarOverride { get; set; }

    /// <summary>Specifies the MySQL server.</summary>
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

    /// <summary>Selects the format of the returned value.</summary>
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
        using var mySql = MySqlFactory();
        PowerShellHelpers.ApplyQueryTimeout(mySql, QueryTimeout, MyInvocation.BoundParameters.ContainsKey(nameof(QueryTimeout)));
        if (!ShouldProcess($"{Server}/{Database}", "Execute MySQL scalar query")) {
            return;
        }
        var (resolvedUsername, resolvedPassword) = PowerShellHelpers.ResolveExplicitCredential(Username, Password, Credential, "MySQL");
        var connectionString = DBAClientX.MySql.BuildConnectionString(Server, Database, resolvedUsername, resolvedPassword);
        if (!PowerShellHelpers.TryValidateConnection(this, "mysql", connectionString, ErrorAction))
        {
            return;
        }
        try {
            var parameters = PowerShellHelpers.ToDictionaryOrNull(Parameters);
            object? result;
            if (ScalarOverride is not null)
            {
                result = await PowerShellHelpers.InvokeOverrideAsync<object?>(ScalarOverride, this, parameters, resolvedUsername, resolvedPassword).ConfigureAwait(false);
            }
            else
            {
                result = await mySql.ExecuteScalarAsync(Server, Database, resolvedUsername, resolvedPassword, Query, parameters, cancellationToken: CancelToken).ConfigureAwait(false);
            }
            DbaXScalarWriter.Write(result, ReturnType, WriteObject);
        } catch (Exception ex) {
            PowerShellHelpers.ReportExecutionError(this, ex, ErrorAction, "InvokeDbaXMySqlScalar", Database, Query);
        }
    }
}
