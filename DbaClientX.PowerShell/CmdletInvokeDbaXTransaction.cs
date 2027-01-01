namespace DBAClientX.PowerShell;

/// <summary>Runs a script block inside a SQL Server transaction.</summary>
/// <para>Creates a SQL Server client, begins a transaction, invokes the script block, and commits on success.</para>
/// <para>An error that a cmdlet in the script block reports stops the block and rolls the transaction back. To let a cmdlet fail without undoing the rest, give it its own -ErrorAction or catch its error inside the block.</para>
/// <para>Errors from functions of script modules and exit codes of programs do not stop the block. Call such functions with -ErrorAction Stop; after a program, check $LASTEXITCODE and throw.</para>
/// <example>
/// <para>Update a row through the transaction client. The cmdlet commits after the script block succeeds.</para>
/// <code>Invoke-DbaXTransaction -Server 'sql01' -Database 'App' -ScriptBlock { param($client) $client.ExecuteNonQuery('sql01', 'App', $true, 'UPDATE Jobs SET Enabled = 1 WHERE Id = 42', $null, $true) }</code>
/// </example>
[Cmdlet(VerbsLifecycle.Invoke, "DbaXTransaction", SupportsShouldProcess = true, ConfirmImpact = ConfirmImpact.Medium)]
[CmdletBinding()]
public sealed class CmdletInvokeDbaXTransaction : DbaXSqlServerConnectionCmdlet
{
    /// <summary>
    /// SQL Server instance: a name, a connection string, or a connection from New-DbaXConnection, from a parameter or
    /// the pipeline. Each piped server runs the script block in its own transaction.
    /// </summary>
    [Parameter(Mandatory = true, ValueFromPipeline = true, ValueFromPipelineByPropertyName = true)]
    [Alias("DBServer", "SqlInstance", "Instance")]
    [ValidateNotNullOrEmpty]
    public SqlServerConnectionSettings Server { get; set; } = null!;

    /// <summary>
    /// Database to run in. When omitted, the connection's database is used, or master.
    /// </summary>
    [Parameter]
    [ValidateNotNullOrEmpty]
    public string Database { get; set; } = string.Empty;

    /// <summary>Script block executed with the transaction client as the first argument.</summary>
    [Parameter(Mandatory = true)]
    [ValidateNotNull]
    public ScriptBlock ScriptBlock { get; set; } = null!;

    /// <summary>Command timeout to assign to the transaction client. Specify 0 for no timeout.</summary>
    [Parameter]
    [ValidateRange(0, int.MaxValue)]
    public int QueryTimeout { get; set; }

    /// <summary>Isolation level to use for the transaction.</summary>
    [Parameter]
    public IsolationLevel IsolationLevel { get; set; } = IsolationLevel.ReadCommitted;

    /// <summary>Additional arguments passed to the script block after the transaction client.</summary>
    [Parameter]
    public object[]? ArgumentList { get; set; }

    /// <inheritdoc />
    /// <remarks>The script block runs on the pipeline thread, so this hook completes without awaiting.</remarks>
    protected override Task ProcessRecordAsync()
    {
        var connection = ResolveConnection(Server, Database);
        var target = string.IsNullOrEmpty(connection.Database) ? connection.ToString() : $"{connection}/{connection.Database}";
        if (!ShouldProcess(target, "Execute SQL Server transaction"))
        {
            return Task.CompletedTask;
        }

        var connectionString = connection.BuildConnectionString();
        if (!DbaXTransactionFactoryOverrides.HasOverride(this, "SqlServer"))
        {
            if (!PowerShellHelpers.TryValidateConnection(this, "sqlserver", connectionString, this.ResolveErrorAction()))
            {
                return Task.CompletedTask;
            }
        }

        DbaXTransactionRunner.Execute(
            this,
            "SQL Server",
            () => DbaXTransactionFactoryOverrides.CreateClient(this, "SqlServer", static () => new DBAClientX.SqlServer()),
            client => BeginTransaction(client, connection, connectionString),
            ScriptBlock,
            ArgumentList,
            QueryTimeout,
            MyInvocation.BoundParameters.ContainsKey(nameof(QueryTimeout)));
        return Task.CompletedTask;
    }

    private void BeginTransaction(object client, SqlServerConnectionSettings connection, string connectionString)
    {
        if (client is DBAClientX.SqlServer sqlServer)
        {
            connection.ApplyTo(sqlServer).BeginTransaction(connectionString, IsolationLevel);
            return;
        }

        // Script-defined test clients take the discrete connection values.
        var credentials = PowerShellHelpers.ResolveSqlServerCredential(Username, Password, Credential);
        DbaXTransactionRunner.InvokeBeginTransaction(
            client,
            connection.ToString(),
            connection.Database ?? string.Empty,
            credentials.IntegratedSecurity,
            IsolationLevel,
            credentials.Username,
            credentials.Password);
    }
}
