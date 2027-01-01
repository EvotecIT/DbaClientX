namespace DBAClientX.PowerShell;

/// <summary>Runs a script block inside an Oracle transaction.</summary>
/// <para>Creates an Oracle client, begins a transaction, invokes the script block, and commits on success.</para>
/// <para>An error that a cmdlet in the script block reports stops the block and rolls the transaction back. To let a cmdlet fail without undoing the rest, give it its own -ErrorAction or catch its error inside the block.</para>
/// <para>Errors from functions of script modules and exit codes of programs do not stop the block. Call such functions with -ErrorAction Stop; after a program, check $LASTEXITCODE and throw.</para>
/// <example>
/// <para>Use the same credential inside the transaction script block.</para>
/// <code>Invoke-DbaXOracleTransaction -Server 'oracle01' -Database 'FREEPDB1' -Credential $credential -ArgumentList $credential -ScriptBlock { param($client, $login) $client.ExecuteNonQuery('oracle01', 'FREEPDB1', $login.UserName, $login.GetNetworkCredential().Password, 'UPDATE Jobs SET Enabled = 1 WHERE Id = 42', $null, $true) }</code>
/// </example>
[Cmdlet(VerbsLifecycle.Invoke, "DbaXOracleTransaction", SupportsShouldProcess = true, ConfirmImpact = ConfirmImpact.Medium)]
[CmdletBinding()]
public sealed class CmdletInvokeDbaXOracleTransaction : PSCmdlet
{
    /// <summary>Specifies the Oracle server.</summary>
    [Parameter(Mandatory = true)]
    [Alias("DBServer", "SqlInstance", "Instance")]
    [ValidateNotNullOrEmpty]
    public string Server { get; set; } = string.Empty;

    /// <summary>Defines the Oracle service name.</summary>
    [Parameter(Mandatory = true)]
    [Alias("ServiceName")]
    [ValidateNotNullOrEmpty]
    public string Database { get; set; } = string.Empty;

    /// <summary>Script block executed with the transaction client as the first argument.</summary>
    [Parameter(Mandatory = true)]
    [ValidateNotNull]
    public ScriptBlock ScriptBlock { get; set; } = null!;

    /// <summary>Oracle user name.</summary>
    [Parameter]
    public string Username { get; set; } = string.Empty;

    /// <summary>Oracle password.</summary>
    [Parameter]
    public string Password { get; set; } = string.Empty;

    /// <summary>Oracle credential.</summary>
    [Parameter]
    [Alias("SqlCredential")]
    [Credential]
    public PSCredential? Credential { get; set; }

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
    protected override void ProcessRecord()
    {
        if (!ShouldProcess($"{Server}/{Database}", "Execute Oracle transaction"))
        {
            return;
        }

        var credentials = PowerShellHelpers.ResolveExplicitCredential(Username, Password, Credential, "Oracle");
        if (!DbaXTransactionFactoryOverrides.HasOverride(this, "Oracle"))
        {
            var connectionString = DBAClientX.Oracle.BuildConnectionString(Server, Database, credentials.Username, credentials.Password);
            if (!PowerShellHelpers.TryValidateConnection(this, "oracle", connectionString, this.ResolveErrorAction()))
            {
                return;
            }
        }

        DbaXTransactionRunner.Execute(
            this,
            "Oracle",
            () => DbaXTransactionFactoryOverrides.CreateClient(this, "Oracle", static () => new DBAClientX.Oracle()),
            client => BeginTransaction(client, credentials),
            ScriptBlock,
            ArgumentList,
            QueryTimeout,
            MyInvocation.BoundParameters.ContainsKey(nameof(QueryTimeout)));
    }

    private void BeginTransaction(object client, (string Username, string Password) credentials)
    {
        if (client is DBAClientX.Oracle oracle)
        {
            oracle.BeginTransaction(Server, Database, credentials.Username, credentials.Password, IsolationLevel);
            return;
        }

        DbaXTransactionRunner.InvokeBeginTransaction(client, Server, Database, credentials.Username, credentials.Password, IsolationLevel);
    }
}
