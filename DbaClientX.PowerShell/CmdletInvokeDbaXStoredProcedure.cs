namespace DBAClientX.PowerShell;

/// <summary>Invokes a stored procedure through a DbaClientX provider.</summary>
/// <example>
/// <summary>Execute a SQL Server stored procedure.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Invoke-DbaXStoredProcedure -Provider SqlServer -ConnectionString $connectionString -Procedure dbo.GetUsers -ReturnType PSObject</code>
/// <para>Executes the stored procedure and converts rows to PowerShell objects.</para>
/// </example>
/// <example>
/// <summary>Execute a stored procedure on several SQL Server instances.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>'sql01', 'sql02' | Invoke-DbaXStoredProcedure -Database app -Procedure dbo.GetUsers -TrustServerCertificate</code>
/// <para>Runs the procedure on each instance in turn.</para>
/// </example>
[Cmdlet(VerbsLifecycle.Invoke, "DbaXStoredProcedure", DefaultParameterSetName = "ConnectionString", SupportsShouldProcess = true)]
[CmdletBinding()]
public sealed class CmdletInvokeDbaXStoredProcedure : DbaXSqlServerConnectionCmdlet
{
    /// <summary>Provider used to execute the stored procedure.</summary>
    [Parameter(Mandatory = true, ParameterSetName = "ConnectionString")]
    public DbaXProvider Provider { get; set; }

    /// <summary>Provider connection string.</summary>
    [Parameter(Mandatory = true, ParameterSetName = "ConnectionString")]
    [ValidateNotNullOrEmpty]
    public string ConnectionString { get; set; } = string.Empty;

    /// <summary>
    /// One or more SQL Server instances: names, connection strings, or connections from New-DbaXConnection.
    /// </summary>
    [Parameter(Mandatory = true, ParameterSetName = "Server", ValueFromPipeline = true, ValueFromPipelineByPropertyName = true)]
    [Alias("SqlInstance", "Instance", "DBServer")]
    [ValidateNotNullOrEmpty]
    public SqlServerConnectionSettings[] Server { get; set; } = Array.Empty<SqlServerConnectionSettings>();

    /// <summary>Database to run in. When omitted, the connection's database is used, or master.</summary>
    [Parameter(ParameterSetName = "Server")]
    [ValidateNotNullOrEmpty]
    public string? Database { get; set; }

    /// <summary>Stored procedure name.</summary>
    [Parameter(Mandatory = true)]
    [ValidateNotNullOrEmpty]
    public string Procedure { get; set; } = string.Empty;

    /// <summary>Optional procedure parameters.</summary>
    [Parameter(Mandatory = false)]
    public Hashtable? Parameters { get; set; }

    /// <summary>Executes through an active provider transaction when supported.</summary>
    [Parameter(Mandatory = false)]
    public SwitchParameter UseTransaction { get; set; }

    /// <summary>Streams result rows instead of buffering the result. On Windows PowerShell 5.1 the result is still read in full and a warning says so.</summary>
    [Parameter(Mandatory = false)]
    public SwitchParameter Stream { get; set; }

    /// <summary>Controls the returned object format. Defaults to PSObject so an ordinary PowerShell query emits every row.</summary>
    [Parameter(Mandatory = false)]
    [Alias("As")]
    public ReturnType ReturnType { get; set; } = ReturnType.PSObject;

    /// <summary>Optional command timeout in seconds. Specify 0 for no timeout.</summary>
    [Parameter(Mandatory = false)]
    [ValidateRange(0, int.MaxValue)]
    public int QueryTimeout { get; set; }

    /// <inheritdoc />
    protected override Task ProcessRecordAsync()
        => PowerShellHelpers.ExecuteWithSafeProviderErrorsAsync(this, ExecuteAsync, Procedure);

    private async Task ExecuteAsync()
    {
        PowerShellHelpers.RejectFullConnectionTransactionSwitch(UseTransaction, MyInvocation.MyCommand.Name);
        var parameters = PowerShellHelpers.ToDictionaryOrNull(Parameters);
#if !(NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER)
        if (Stream.IsPresent)
        {
            WriteWarning("Windows PowerShell 5.1 reads stored procedure results in full; PowerShell 7 streams them.");
        }
#endif

        if (ParameterSetName == "Server")
        {
            await ForEachServerAsync(Server, Database, "InvokeDbaXStoredProcedure", async (client, connection, connectionString) =>
            {
                if (ShouldProcess($"{connection}: {Procedure}", "Execute SqlServer stored procedure"))
                {
                    await ExecuteSqlServerAsync(client, connectionString, parameters).ConfigureAwait(false);
                }
            }).ConfigureAwait(false);
            return;
        }

        if (Provider == DbaXProvider.SQLite)
        {
            throw new PSArgumentException("SQLite does not expose stored procedure execution.", nameof(Provider));
        }

        if (Provider != DbaXProvider.SqlServer && HasSqlServerConnectionParameters())
        {
            throw new PSArgumentException("Sign-in and connection parameters apply to SQL Server only. Put them in the connection string for other providers.");
        }

        if (!ShouldProcess(Procedure, $"Execute {Provider} stored procedure"))
        {
            return;
        }

#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER
        if (Stream.IsPresent && Provider != DbaXProvider.SqlServer)
        {
            throw new NotSupportedException("Stored procedure streaming with a full connection string is currently exposed by DbaClientX for SQL Server only.");
        }
#endif

        if (Provider == DbaXProvider.SqlServer)
        {
            using var client = CreateClient(ConnectionString, out var connectionString);
            await ExecuteSqlServerAsync(client, connectionString, parameters).ConfigureAwait(false);
            return;
        }

        object? result = Provider switch
        {
            DbaXProvider.PostgreSql => await ExecutePostgreSqlAsync(parameters).ConfigureAwait(false),
            DbaXProvider.MySql => await ExecuteMySqlAsync(parameters).ConfigureAwait(false),
            DbaXProvider.Oracle => await ExecuteOracleAsync(parameters).ConfigureAwait(false),
            _ => throw new PSArgumentException($"Provider '{Provider}' is not supported.", nameof(Provider))
        };
        DbaXResultWriter.WriteResult(result, ReturnType, WriteObject);
    }

    private async Task ExecuteSqlServerAsync(DBAClientX.SqlServer client, string connectionString, IDictionary<string, object?>? parameters)
    {
        ConfigureClient(client).ReturnType = ReturnType;
#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER
        if (Stream.IsPresent && !RequiresBufferedAggregate())
        {
            await DbaXResultWriter.WriteRowsAsync(client.ExecuteStoredProcedureStreamAsync(connectionString, Procedure, parameters, UseTransaction.IsPresent, CancelToken), ReturnType, WriteObject).ConfigureAwait(false);
            return;
        }
#endif
        var result = await client.ExecuteStoredProcedureAsync(connectionString, Procedure, parameters, UseTransaction.IsPresent, CancelToken).ConfigureAwait(false);
        DbaXResultWriter.WriteResult(result, ReturnType, WriteObject);
    }

    private async Task<object?> ExecutePostgreSqlAsync(IDictionary<string, object?>? parameters)
    {
        using var client = ConfigureClient(new DBAClientX.PostgreSql { ReturnType = ReturnType });
        return await client.ExecuteStoredProcedureAsync(ConnectionString, Procedure, parameters, UseTransaction.IsPresent, CancelToken).ConfigureAwait(false);
    }

    private async Task<object?> ExecuteMySqlAsync(IDictionary<string, object?>? parameters)
    {
        using var client = ConfigureClient(new DBAClientX.MySql { ReturnType = ReturnType });
        return await client.ExecuteStoredProcedureAsync(ConnectionString, Procedure, parameters, UseTransaction.IsPresent, CancelToken).ConfigureAwait(false);
    }

    private async Task<object?> ExecuteOracleAsync(IDictionary<string, object?>? parameters)
    {
        using var client = ConfigureClient(new DBAClientX.Oracle { ReturnType = ReturnType });
        return await client.ExecuteStoredProcedureAsync(ConnectionString, Procedure, parameters, UseTransaction.IsPresent, CancelToken).ConfigureAwait(false);
    }

    private bool RequiresBufferedAggregate()
        => ReturnType == ReturnType.DataTable || ReturnType == ReturnType.DataSet;

    private T ConfigureClient<T>(T client) where T : DatabaseClientBase
    {
        PowerShellHelpers.ApplyQueryTimeout(client, QueryTimeout, MyInvocation.BoundParameters.ContainsKey(nameof(QueryTimeout)));
        return PowerShellHelpers.WriteProviderMessagesToVerbose(client, WriteVerbose);
    }
}
