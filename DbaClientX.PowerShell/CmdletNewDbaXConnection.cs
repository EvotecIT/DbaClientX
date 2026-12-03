namespace DBAClientX.PowerShell;

/// <summary>Creates reusable SQL Server connection settings that every DbaClientX SQL Server cmdlet accepts.</summary>
/// <para>
/// Returns settings, not an open connection: nothing connects until a command runs. Pass the result to -Server (or its
/// -SqlInstance alias) of any SQL Server cmdlet, or pipe it in. Parameters given to that cmdlet are applied on top,
/// so -Database or -Credential there wins over the value stored here.
/// </para>
/// <example>
/// <summary>Sign in once and reuse the connection.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>$sql = New-DbaXConnection -Server sql01 -Database app -SqlCredential (Get-Credential) -TrustServerCertificate
/// Invoke-DbaXQuery -Server $sql -Query 'SELECT COUNT(*) FROM dbo.Users' -As SingleValue
/// Get-DbaXAgentJob -Server $sql</code>
/// <para>Stores the server, database and SQL login once and uses them for every command.</para>
/// </example>
/// <example>
/// <summary>Connect to Azure SQL with a Microsoft Entra ID token.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>$token = Get-AzAccessToken -ResourceUrl 'https://database.windows.net/'
/// $sql = New-DbaXConnection -Server 'myserver.database.windows.net' -Database app -AccessToken $token
/// Invoke-DbaXQuery -Server $sql -Query 'SELECT SUSER_SNAME()' -As SingleValue</code>
/// <para>Uses the access token for sign-in. The token's expiry is read from the token.</para>
/// </example>
/// <example>
/// <summary>Read from an availability group secondary.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>New-DbaXConnection -Server aglistener -Database app -ApplicationIntent ReadOnly -MultiSubnetFailover |
///     Invoke-DbaXQuery -Query 'SELECT @@SERVERNAME AS ServerName'</code>
/// <para>Routes the connection to a readable secondary replica and fails over quickly across subnets.</para>
/// </example>
[Cmdlet(VerbsCommon.New, "DbaXConnection")]
[OutputType(typeof(SqlServerConnectionSettings))]
public sealed class CmdletNewDbaXConnection : DbaXSqlServerConnectionCmdlet
{
    /// <summary>
    /// One or more SQL Server instances: names such as sql01, sql01\INSTANCE or sql01,1433, connection strings, or
    /// existing connections to copy and adjust.
    /// </summary>
    [Parameter(Mandatory = true, Position = 0, ValueFromPipeline = true, ValueFromPipelineByPropertyName = true)]
    [Alias("SqlInstance", "Instance", "DBServer")]
    [ValidateNotNullOrEmpty]
    public SqlServerConnectionSettings[] Server { get; set; } = Array.Empty<SqlServerConnectionSettings>();

    /// <summary>Database to connect to. When omitted, the database named by a connection string is used, or master.</summary>
    [Parameter]
    [ValidateNotNullOrEmpty]
    public string? Database { get; set; }

    /// <inheritdoc />
    protected override Task ProcessRecordAsync()
    {
        var errorAction = this.ResolveErrorAction();
        foreach (var server in Server)
        {
            SqlServerConnectionSettings connection;
            try
            {
                connection = ResolveConnection(server, Database);
                // Settings that cannot form a connection string fail here rather than at first use.
                connection.BuildConnectionString();
            }
            catch (Exception ex) when (ex is not PipelineStoppedException)
            {
                PowerShellHelpers.ReportExecutionError(this, ex, errorAction, "NewDbaXConnection", server?.ToString());
                continue;
            }

            WriteObject(connection);
        }

        return Task.CompletedTask;
    }
}
