namespace DBAClientX.PowerShell;

/// <summary>
/// Connection parameters and error handling shared by the SQL Server backup, restore and integrity cmdlets.
/// The workflows themselves live in <see cref="DBAClientX.SqlServer"/>.
/// </summary>
public abstract class DbaXSqlServerOperationCmdlet : AsyncPSCmdlet
{
    internal static Func<DBAClientX.SqlServer> SqlServerFactory { get; set; } = () => new DBAClientX.SqlServer();

    /// <summary>
    /// SQL Server instance. Instance names, and objects with a SqlInstance property such as the output of
    /// these cmdlets or dbatools, can come from the pipeline.
    /// </summary>
    [Parameter(Mandatory = true, Position = 0, ValueFromPipeline = true, ValueFromPipelineByPropertyName = true)]
    [Alias("SqlInstance", "Instance", "DBServer")]
    [ValidateNotNullOrEmpty]
    public string[] Server { get; set; } = Array.Empty<string>();

    /// <summary>Optional user name for SQL authentication. Windows authentication is used when no credential is given.</summary>
    [Parameter]
    public string Username { get; set; } = string.Empty;

    /// <summary>Optional password for SQL authentication.</summary>
    [Parameter]
    public string Password { get; set; } = string.Empty;

    /// <summary>Optional SQL authentication credential.</summary>
    [Parameter]
    [Alias("SqlCredential")]
    [Credential]
    public PSCredential? Credential { get; set; }

    /// <summary>Trusts the SQL Server TLS certificate without validating the certificate chain.</summary>
    [Parameter]
    public SwitchParameter TrustServerCertificate { get; set; }

    /// <summary>Timeout in seconds for each command. Defaults to one hour.</summary>
    [Parameter]
    [ValidateRange(1, int.MaxValue)]
    public int CommandTimeout { get; set; } = 3600;

    private protected ActionPreference ErrorAction { get; private set; }

    /// <summary>Error identifier prefix for records this cmdlet writes.</summary>
    private protected abstract string ErrorIdPrefix { get; }

    /// <summary>Resolves the effective error action before pipeline input arrives.</summary>
    protected override Task BeginProcessingAsync()
    {
        ErrorAction = this.ResolveErrorAction();
        return Task.CompletedTask;
    }

    /// <summary>Builds a connection string to master on the given instance.</summary>
    private protected string BuildConnectionString(string server)
    {
        var (username, password, integratedSecurity) = PowerShellHelpers.ResolveSqlServerCredential(Username, Password, Credential);
        return DBAClientX.SqlServer.BuildConnectionString(
            server,
            "master",
            integratedSecurity,
            username,
            password,
            trustServerCertificate: TrustServerCertificate.IsPresent);
    }

    /// <summary>
    /// Builds the connection string for one server and reports a failure against that server, so a bad entry does
    /// not stop the others unless the error action is Stop.
    /// </summary>
    /// <returns><c>true</c> when the connection string was built.</returns>
    private protected bool TryBuildConnectionString(string server, out string connectionString)
    {
        try
        {
            connectionString = BuildConnectionString(server);
            return true;
        }
        catch (Exception ex) when (ex is not PipelineStoppedException)
        {
            connectionString = string.Empty;
            PowerShellHelpers.ReportExecutionError(this, ex, ErrorAction, ErrorIdPrefix, server);
            return false;
        }
    }

    /// <summary>Runs one operation and reports a failure as an error record for that target.</summary>
    /// <returns><c>true</c> when the operation completed.</returns>
    private protected async Task<bool> RunAsync(object target, Func<Task> operation)
    {
        try
        {
            await operation().ConfigureAwait(false);
            return true;
        }
        catch (Exception ex) when (ex is not PipelineStoppedException)
        {
            PowerShellHelpers.ReportExecutionError(this, ex, ErrorAction, ErrorIdPrefix, target);
            return false;
        }
    }

    /// <summary>Writes a result with a SqlInstance property naming the server it came from.</summary>
    private protected void WriteResult(string server, object result)
    {
        var output = PSObject.AsPSObject(result);
        output.Properties.Remove("SqlInstance");
        output.Properties.Add(new PSNoteProperty("SqlInstance", server));
        WriteObject(output);
    }
}
