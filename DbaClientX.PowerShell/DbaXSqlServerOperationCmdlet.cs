namespace DBAClientX.PowerShell;

/// <summary>
/// Connection parameters and error handling shared by the SQL Server backup, restore and integrity cmdlets.
/// The workflows themselves live in <see cref="DBAClientX.SqlServer"/>.
/// </summary>
public abstract class DbaXSqlServerOperationCmdlet : DbaXSqlServerConnectionCmdlet
{
    internal static Func<DBAClientX.SqlServer> SqlServerFactory { get; set; } = () => new DBAClientX.SqlServer();

    /// <summary>
    /// SQL Server instance: a name, a connection string, or a connection from New-DbaXConnection. Instance names, and
    /// objects with a SqlInstance property such as the output of these cmdlets or dbatools, can come from the pipeline.
    /// </summary>
    [Parameter(Mandatory = true, Position = 0, ValueFromPipeline = true, ValueFromPipelineByPropertyName = true)]
    [Alias("SqlInstance", "Instance", "DBServer")]
    [ValidateNotNullOrEmpty]
    public SqlServerConnectionSettings[] Server { get; set; } = Array.Empty<SqlServerConnectionSettings>();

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
    private protected string BuildConnectionString(SqlServerConnectionSettings server)
        => ResolveConnection(server, "master").BuildConnectionString();

    /// <summary>Creates a client configured to sign in to the given instance.</summary>
    private protected DBAClientX.SqlServer CreateClient(SqlServerConnectionSettings server)
        => ResolveConnection(server, "master").ApplyTo(SqlServerFactory());

    /// <summary>
    /// Builds the connection string for one server and reports a failure against that server, so a bad entry does
    /// not stop the others unless the error action is Stop.
    /// </summary>
    /// <returns><c>true</c> when the connection string was built.</returns>
    private protected bool TryBuildConnectionString(SqlServerConnectionSettings server, out string connectionString)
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
        catch (Exception ex) when (ex is not PipelineStoppedException
            && !(ex is OperationCanceledException && CancelToken.IsCancellationRequested))
        {
            PowerShellHelpers.ReportExecutionError(this, ex, ErrorAction, ErrorIdPrefix, target);
            return false;
        }
    }

    /// <summary>
    /// Writes a result with a SqlInstance property naming the server it came from, with any -Port applied, so piping
    /// the result on reaches the same instance.
    /// </summary>
    private protected void WriteResult(SqlServerConnectionSettings server, object result)
    {
        var output = PSObject.AsPSObject(result);
        output.Properties.Remove("SqlInstance");
        output.Properties.Add(new PSNoteProperty("SqlInstance", ResolveConnection(server, "master").ToString()));
        WriteObject(output);
    }
}
