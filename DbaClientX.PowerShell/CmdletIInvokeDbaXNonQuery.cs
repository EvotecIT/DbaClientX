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
public sealed class CmdletIInvokeDbaXNonQuery : PSCmdlet {
    internal static Func<DBAClientX.SqlServer> SqlServerFactory { get; set; } = () => new DBAClientX.SqlServer();
    internal static ScriptBlock? NonQueryOverride { get; set; }
    /// <summary>Specifies the SQL Server instance.</summary>
    [Parameter(Mandatory = true, ParameterSetName = "DefaultCredentials", ValueFromPipeline = true, ValueFromPipelineByPropertyName = true)]
    [Parameter(Mandatory = true, ParameterSetName = "File", ValueFromPipeline = true, ValueFromPipelineByPropertyName = true)]
    [Alias("DBServer", "SqlInstance", "Instance")]
    [ValidateNotNullOrEmpty]
    public string[] Server { get; set; } = Array.Empty<string>();

    /// <summary>Defines the target database.</summary>
    [Parameter(Mandatory = true, ParameterSetName = "DefaultCredentials")]
    [Parameter(Mandatory = true, ParameterSetName = "File")]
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

    /// <summary>Optional user name for SQL authentication.</summary>
    [Parameter(Mandatory = false, ParameterSetName = "DefaultCredentials")]
    [Parameter(Mandatory = false, ParameterSetName = "File")]
    public string Username { get; set; } = string.Empty;

    /// <summary>Optional password for SQL authentication.</summary>
    [Parameter(Mandatory = false, ParameterSetName = "DefaultCredentials")]
    [Parameter(Mandatory = false, ParameterSetName = "File")]
    public string Password { get; set; } = string.Empty;

    /// <summary>Optional SQL authentication credential.</summary>
    [Parameter(Mandatory = false, ParameterSetName = "DefaultCredentials")]
    [Parameter(Mandatory = false, ParameterSetName = "File")]
    [Alias("SqlCredential")]
    [Credential]
    public PSCredential? Credential { get; set; }

    /// <summary>Trusts the SQL Server TLS certificate without validating the certificate chain.</summary>
    [Parameter(Mandatory = false, ParameterSetName = "DefaultCredentials")]
    [Parameter(Mandatory = false, ParameterSetName = "File")]
    public SwitchParameter TrustServerCertificate { get; set; }

    private ActionPreference ErrorAction;
    private DBAClientX.SqlServer? _session;
    private bool _wantSession;
    private const string ErrorIdPrefix = "InvokeDbaXNonQuery";

    /// <summary>
    /// Initializes cmdlet state before pipeline execution begins.
    /// </summary>
    protected override void BeginProcessing() {
        ErrorAction = this.ResolveErrorAction();
    }

    /// <summary>
    /// Processes input and performs the cmdlet's primary work.
    /// </summary>
    protected override void ProcessRecord() {
        var batches = ResolveBatches();
        foreach (var server in Server) {
            // A script is confirmed as a whole: declining one batch, such as a USE, must not let later batches run
            // somewhere else. -WhatIf and a declined prompt therefore skip the server without connecting.
            var script = batches.Count > 1;
            if (script && !ShouldProcess($"{server}/{Database}", $"Execute SQL Server script ({batches.Count} batches)")) {
                continue;
            }

            _wantSession = script && !HasOverride();
            try {
                foreach (var batch in batches) {
                    if (!Execute(server, batch, confirmed: script)) {
                        break;
                    }
                }
            } finally {
                _wantSession = false;
                EndSession();
            }
        }
    }

    /// <summary>Runs one batch against one server and writes the affected row count. Returns false when it failed.</summary>
    private bool Execute(string server, string query, bool confirmed) {
        if (!confirmed && !ShouldProcess($"{server}/{Database}", "Execute SQL Server non-query")) {
            return true;
        }
        if (!TryBeginSession(server)) {
            return false;
        }
        try {
            var parameters = PowerShellHelpers.ToDictionaryOrNull(Parameters);
            if (NonQueryOverride is not null)
            {
                var result = PowerShellHelpers.InvokeOverrideAsync<object?>(NonQueryOverride, this, parameters)
                    .ConfigureAwait(false)
                    .GetAwaiter()
                    .GetResult();
                if (result != null)
                {
                    WriteObject(result);
                }
                return true;
            }

            var connectionString = BuildConnectionString(server);
            if (!PowerShellHelpers.TryValidateConnection(this, "sqlserver", connectionString, ErrorAction))
            {
                return false;
            }

            using var sqlServerLease = LeaseSqlServer();
            var sqlServer = sqlServerLease.Client;
            var affected = sqlServer.ExecuteNonQuery(connectionString, query, parameters);
            WriteObject(affected);
            return true;
        } catch (Exception ex) {
            PowerShellHelpers.ReportExecutionError(this, ex, ErrorAction, "InvokeDbaXNonQuery", Database, query);
            return false;
        }
    }

    private IReadOnlyList<string> ResolveBatches() {
        if (ParameterSetName != "File") {
            return DBAClientX.SqlServer.SplitBatches(Query);
        }

        var batches = new List<string>();
        foreach (var file in InputFile) {
            var path = SessionState.Path.GetUnresolvedProviderPathFromPSPath(file);
            batches.AddRange(DBAClientX.SqlServer.SplitBatches(File.ReadAllText(path)));
        }

        return batches;
    }

    /// <summary>
    /// Opens one connection per server for a script with several batches, so temporary tables, SET options and USE
    /// carry from one batch to the next as they do in SQL Server Management Studio. The connection opens with the
    /// first approved batch, so -WhatIf never connects. Returns false when it failed.
    /// </summary>
    private bool TryBeginSession(string server) {
        if (!_wantSession || _session is not null) {
            return true;
        }

        var session = CreateSqlServer();
        try {
            session.BeginSession(BuildConnectionString(server));
            _session = session;
            return true;
        } catch (Exception ex) {
            session.Dispose();
            PowerShellHelpers.ReportExecutionError(this, ex, ErrorAction, ErrorIdPrefix, server);
            return false;
        }
    }

    private void EndSession() {
        var session = _session;
        _session = null;
        session?.Dispose();
    }

    private string BuildConnectionString(string server) {
        var (resolvedUsername, resolvedPassword, integratedSecurity) = PowerShellHelpers.ResolveSqlServerCredential(Username, Password, Credential);
        return DBAClientX.SqlServer.BuildConnectionString(
            server,
            Database,
            integratedSecurity,
            resolvedUsername,
            resolvedPassword,
            trustServerCertificate: TrustServerCertificate.IsPresent);
    }

    /// <summary>Uses the open session client, or a new client that the caller disposes.</summary>
    private SqlServerLease LeaseSqlServer()
        => _session is null ? new SqlServerLease(CreateSqlServer(), owned: true) : new SqlServerLease(_session, owned: false);

    private readonly struct SqlServerLease : IDisposable {
        private readonly bool _owned;

        internal SqlServerLease(DBAClientX.SqlServer client, bool owned) {
            Client = client;
            _owned = owned;
        }

        internal DBAClientX.SqlServer Client { get; }

        public void Dispose() {
            if (_owned) {
                Client.Dispose();
            }
        }
    }

    private static bool HasOverride() => NonQueryOverride is not null;

    private DBAClientX.SqlServer CreateSqlServer()
    {
        var sqlServer = SqlServerFactory();
        PowerShellHelpers.ApplyQueryTimeout(sqlServer, QueryTimeout, MyInvocation.BoundParameters.ContainsKey(nameof(QueryTimeout)));
        return PowerShellHelpers.WriteProviderMessagesToVerbose(sqlServer, WriteVerbose);
    }
}
