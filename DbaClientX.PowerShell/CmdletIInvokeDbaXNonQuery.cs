namespace DBAClientX.PowerShell;

/// <summary>Executes a non-query SQL command against SQL Server.</summary>
/// <para>Runs an SQL statement such as INSERT, UPDATE, or DELETE and returns the number of affected rows.</para>
/// <para>Supports SQL authentication or integrated security based on provided credentials.</para>
/// <list type="alertSet">
/// <item>
/// <term>Note</term>
/// <description>Use caution with destructive statements; the cmdlet respects <c>-WhatIf</c> and <c>-Confirm</c>.</description>
/// </item>
/// </list>
/// <example>
/// <summary>Create and populate a local temporary table.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>$sql = @'
/// CREATE TABLE #DbaClientXDemo
/// (
///     Id int NOT NULL,
///     Name nvarchar(50) NOT NULL
/// );
///
/// INSERT INTO #DbaClientXDemo (Id, Name)
/// VALUES (1, N'Alpha'), (2, N'Beta');
/// '@
///
/// Invoke-DbaXNonQuery -Server 'localhost' -Database 'master' -TrustServerCertificate -Query $sql</code>
/// <para>Executes a multi-line command and returns the number of affected rows.</para>
/// </example>
/// <example>
/// <summary>Run a command with SQL authentication.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>$credential = Get-Credential 'app_writer'
/// Invoke-DbaXNonQuery -Server 'sql01' -Database 'app' -Query 'UPDATE dbo.Users SET LastSeenUtc = SYSUTCDATETIME() WHERE Id = @Id' -Credential $credential -Parameters @{ Id = 42 }</code>
/// <para>Executes the statement using the supplied credentials.</para>
/// </example>
/// <seealso href="https://learn.microsoft.com/dotnet/framework/data/adonet/using-sqlclient">Using SqlClient</seealso>
/// <seealso href="https://github.com/EvotecIT/DbaClientX">Project documentation</seealso>
[Cmdlet(VerbsLifecycle.Invoke, "DbaXNonQuery", DefaultParameterSetName = "DefaultCredentials", SupportsShouldProcess = true)]
[CmdletBinding()]
public sealed class CmdletIInvokeDbaXNonQuery : DbaXSqlServerConnectionCmdlet {
    internal static Func<DBAClientX.SqlServer> SqlServerFactory { get; set; } = () => new DBAClientX.SqlServer();
    internal static ScriptBlock? NonQueryOverride { get; set; }
    /// <summary>
    /// Specifies one or more SQL Server instances: names, connection strings, or connections from New-DbaXConnection.
    /// </summary>
    [Parameter(Mandatory = true, ParameterSetName = "DefaultCredentials", ValueFromPipeline = true, ValueFromPipelineByPropertyName = true)]
    [Parameter(Mandatory = true, ParameterSetName = "File", ValueFromPipeline = true, ValueFromPipelineByPropertyName = true)]
    [Alias("DBServer", "SqlInstance", "Instance")]
    [ValidateNotNullOrEmpty]
    public SqlServerConnectionSettings[] Server { get; set; } = Array.Empty<SqlServerConnectionSettings>();

    /// <summary>
    /// Database to run in. When omitted, the connection's database is used, or master.
    /// </summary>
    [Parameter(Mandatory = false, ParameterSetName = "DefaultCredentials")]
    [Parameter(Mandatory = false, ParameterSetName = "File")]
    [ValidateNotNullOrEmpty]
    public string Database { get; set; } = string.Empty;

    /// <summary>The SQL command to execute.</summary>
    [Parameter(Mandatory = true, ParameterSetName = "DefaultCredentials")]
    [ValidateNotNullOrEmpty]
    public string Query { get; set; } = string.Empty;

    /// <summary>
    /// Script files to run, such as deployment scripts saved from SQL Server Management Studio. Lines with only GO
    /// separate batches, as they do for -Query.
    /// </summary>
    [Parameter(Mandatory = true, ParameterSetName = "File")]
    [Alias("File", "FilePath")]
    [ValidateNotNullOrEmpty]
    public string[] InputFile { get; set; } = Array.Empty<string>();

    /// <summary>Sets the command timeout in seconds. Specify 0 for no timeout.</summary>
    [Parameter(Mandatory = false, ParameterSetName = "DefaultCredentials")]
    [Parameter(Mandatory = false, ParameterSetName = "File")]
    [ValidateRange(0, int.MaxValue)]
    public int QueryTimeout { get; set; }

    /// <summary>Provides parameters for the SQL command.</summary>
    [Parameter(Mandatory = false, ParameterSetName = "DefaultCredentials")]
    [Parameter(Mandatory = false, ParameterSetName = "File")]
    public Hashtable? Parameters { get; set; }

    private ActionPreference ErrorAction;
    private const string ErrorIdPrefix = "InvokeDbaXNonQuery";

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
        var batches = ParameterSetName == "File"
            ? SqlServerScriptRunner.ReadScriptFiles(InputFile.Select(file => SessionState.Path.GetUnresolvedProviderPathFromPSPath(file)))
            : DBAClientX.SqlServer.SplitBatches(Query);
        var targets = Server.Select(server => ResolveConnection(server, Database)).ToArray();
        var runner = new SqlServerScriptRunner(CreateSqlServer) {
            ShareSession = !HasOverride(),
            ConfirmScript = (server, count) => ShouldProcess(DescribeTarget(server), $"Execute SQL Server script ({count} batches)"),
            ServerFailed = ReportServerFailure
        };
        await runner.RunAsync(targets, batches, ExecuteAsync, CancelToken).ConfigureAwait(false);
    }

    /// <summary>Runs one batch and writes the affected row count. Returns false when it failed.</summary>
    private async Task<bool> ExecuteAsync(SqlServerScriptBatch batch) {
        if (!batch.ScriptConfirmed && !ShouldProcess(DescribeTarget(batch.Server, batch.Connection.Database), "Execute SQL Server non-query")) {
            return true;
        }
        try {
            var parameters = PowerShellHelpers.ToDictionaryOrNull(Parameters);
            if (NonQueryOverride is not null)
            {
                var result = await PowerShellHelpers.InvokeOverrideAsync<object?>(NonQueryOverride, this, parameters).ConfigureAwait(false);
                if (result != null)
                {
                    WriteObject(result);
                }
                return true;
            }

            var connectionString = batch.ConnectionString;
            if (!PowerShellHelpers.TryValidateConnection(this, "sqlserver", connectionString, ErrorAction))
            {
                return false;
            }

            var affected = await batch.Client.ExecuteNonQueryAsync(connectionString, batch.Text, parameters, cancellationToken: CancelToken).ConfigureAwait(false);
            WriteObject(affected);
            return true;
        } catch (Exception ex) when (ex is not PipelineStoppedException
            && !(ex is OperationCanceledException && CancelToken.IsCancellationRequested)) {
            PowerShellHelpers.ReportExecutionError(this, ex, ErrorAction, ErrorIdPrefix, Database, batch.Text);
            return false;
        }
    }

    /// <summary>Reports a server whose script could not start, such as a session that would not open.</summary>
    private void ReportServerFailure(string server, Exception exception) {
        if (exception is PipelineStoppedException) {
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(exception).Throw();
        }

        PowerShellHelpers.ReportExecutionError(this, exception, ErrorAction, ErrorIdPrefix, server);
    }

    private string DescribeTarget(string server, string? database = null) {
        database = string.IsNullOrEmpty(database) ? Database : database;
        return string.IsNullOrEmpty(database) ? server : $"{server}/{database}";
    }

    private static bool HasOverride() => NonQueryOverride is not null;

    private DBAClientX.SqlServer CreateSqlServer()
    {
        var sqlServer = SqlServerFactory();
        PowerShellHelpers.ApplyQueryTimeout(sqlServer, QueryTimeout, MyInvocation.BoundParameters.ContainsKey(nameof(QueryTimeout)));
        return PowerShellHelpers.WriteProviderMessagesToVerbose(sqlServer, WriteVerbose);
    }
}
