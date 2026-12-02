namespace DBAClientX.PowerShell;

/// <summary>Streams query rows through a DbaClientX provider.</summary>
/// <example>
/// <summary>Stream SQL Server rows.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Invoke-DbaXQueryStream -Provider SqlServer -ConnectionString $connectionString -Query 'SELECT name FROM sys.databases' -ReturnType PSObject</code>
/// <para>Streams query rows without buffering the full result set.</para>
/// </example>
[Cmdlet(VerbsLifecycle.Invoke, "DbaXQueryStream", SupportsShouldProcess = true)]
[CmdletBinding()]
public sealed class CmdletInvokeDbaXQueryStream : AsyncPSCmdlet
{
    /// <summary>Provider used to stream query rows.</summary>
    [Parameter(Mandatory = true)]
    public DbaXProvider Provider { get; set; }

    /// <summary>Provider connection string, or SQLite database path.</summary>
    [Parameter(Mandatory = true)]
    [ValidateNotNullOrEmpty]
    public string ConnectionString { get; set; } = string.Empty;

    /// <summary>Query text to execute.</summary>
    [Parameter(Mandatory = true)]
    [ValidateNotNullOrEmpty]
    public string Query { get; set; } = string.Empty;

    /// <summary>Optional query parameters.</summary>
    [Parameter(Mandatory = false)]
    public Hashtable? Parameters { get; set; }

    /// <summary>Executes through an active provider transaction when supported.</summary>
    [Parameter(Mandatory = false)]
    public SwitchParameter UseTransaction { get; set; }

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
        => PowerShellHelpers.ExecuteWithSafeProviderErrorsAsync(this, ExecuteAsync, Query);

    private async Task ExecuteAsync()
    {
        PowerShellHelpers.RejectFullConnectionTransactionSwitch(UseTransaction, MyInvocation.MyCommand.Name);

        if (!ShouldProcess(Provider.ToString(), $"Stream {Provider} query"))
        {
            return;
        }

#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER
        var parameters = PowerShellHelpers.ToDictionaryOrNull(Parameters);
        switch (Provider)
        {
            case DbaXProvider.SqlServer:
                using (var client = ConfigureClient(new DBAClientX.SqlServer { ReturnType = ReturnType }))
                {
                    if (RequiresBufferedAggregate())
                    {
                        DbaXResultWriter.WriteResult(await client.QueryAsync(ConnectionString, Query, parameters, UseTransaction.IsPresent, CancelToken).ConfigureAwait(false), ReturnType, WriteObject);
                    }
                    else
                    {
                        await DbaXResultWriter.WriteRowsAsync(client.QueryStreamAsync(ConnectionString, Query, parameters, UseTransaction.IsPresent, CancelToken), ReturnType, WriteObject).ConfigureAwait(false);
                    }
                }
                break;
            case DbaXProvider.PostgreSql:
                using (var client = ConfigureClient(new DBAClientX.PostgreSql { ReturnType = ReturnType }))
                {
                    if (RequiresBufferedAggregate())
                    {
                        DbaXResultWriter.WriteResult(await client.QueryAsync(ConnectionString, Query, parameters, UseTransaction.IsPresent, CancelToken).ConfigureAwait(false), ReturnType, WriteObject);
                    }
                    else
                    {
                        await DbaXResultWriter.WriteRowsAsync(client.QueryStreamAsync(ConnectionString, Query, parameters, UseTransaction.IsPresent, CancelToken), ReturnType, WriteObject).ConfigureAwait(false);
                    }
                }
                break;
            case DbaXProvider.MySql:
                using (var client = ConfigureClient(new DBAClientX.MySql { ReturnType = ReturnType }))
                {
                    if (RequiresBufferedAggregate())
                    {
                        DbaXResultWriter.WriteResult(await client.QueryAsync(ConnectionString, Query, parameters, UseTransaction.IsPresent, CancelToken).ConfigureAwait(false), ReturnType, WriteObject);
                    }
                    else
                    {
                        await DbaXResultWriter.WriteRowsAsync(client.QueryStreamAsync(ConnectionString, Query, parameters, UseTransaction.IsPresent, CancelToken), ReturnType, WriteObject).ConfigureAwait(false);
                    }
                }
                break;
            case DbaXProvider.Oracle:
                using (var client = ConfigureClient(new DBAClientX.Oracle { ReturnType = ReturnType }))
                {
                    if (RequiresBufferedAggregate())
                    {
                        DbaXResultWriter.WriteResult(await client.QueryAsync(ConnectionString, Query, parameters, UseTransaction.IsPresent, CancelToken).ConfigureAwait(false), ReturnType, WriteObject);
                    }
                    else
                    {
                        await DbaXResultWriter.WriteRowsAsync(client.QueryStreamAsync(ConnectionString, Query, parameters, UseTransaction.IsPresent, CancelToken), ReturnType, WriteObject).ConfigureAwait(false);
                    }
                }
                break;
            case DbaXProvider.SQLite:
                using (var client = ConfigureClient(new DBAClientX.SQLite { ReturnType = ReturnType }))
                {
                    var connectionString = DbaXProviderHelpers.GetValidatedSQLiteConnectionString(ConnectionString);
                    if (RequiresBufferedAggregate())
                    {
                        DbaXResultWriter.WriteResult(await client.QueryWithConnectionStringAsync(connectionString, Query, parameters, UseTransaction.IsPresent, CancelToken).ConfigureAwait(false), ReturnType, WriteObject);
                    }
                    else
                    {
                        await DbaXResultWriter.WriteRowsAsync(client.QueryStreamWithConnectionStringAsync(connectionString, Query, parameters, UseTransaction.IsPresent, CancelToken), ReturnType, WriteObject).ConfigureAwait(false);
                    }
                }
                break;
            default:
                throw new PSArgumentException($"Provider '{Provider}' is not supported.", nameof(Provider));
        }
#else
        // Windows PowerShell 5.1: the providers expose owned readers here, so rows stream through them.
        var parameters = PowerShellHelpers.ToDictionaryOrNull(Parameters);
        switch (Provider)
        {
            case DbaXProvider.SqlServer:
                using (var client = ConfigureClient(new DBAClientX.SqlServer { ReturnType = ReturnType }))
                {
                    await DbaXReaderStream.WriteAsync(
                        () => client.QueryReaderAsync(ConnectionString, Query, parameters, cancellationToken: CancelToken),
                        ReturnType, WriteObjectAndWait, CancelToken).ConfigureAwait(false);
                }
                break;
            case DbaXProvider.PostgreSql:
                using (var client = ConfigureClient(new DBAClientX.PostgreSql { ReturnType = ReturnType }))
                {
                    await DbaXReaderStream.WriteAsync(
                        () => client.QueryReaderAsync(ConnectionString, Query, parameters, cancellationToken: CancelToken),
                        ReturnType, WriteObjectAndWait, CancelToken).ConfigureAwait(false);
                }
                break;
            case DbaXProvider.MySql:
                using (var client = ConfigureClient(new DBAClientX.MySql { ReturnType = ReturnType }))
                {
                    await DbaXReaderStream.WriteAsync(
                        () => client.QueryReaderAsync(ConnectionString, Query, parameters, cancellationToken: CancelToken),
                        ReturnType, WriteObjectAndWait, CancelToken).ConfigureAwait(false);
                }
                break;
            case DbaXProvider.Oracle:
                using (var client = ConfigureClient(new DBAClientX.Oracle { ReturnType = ReturnType }))
                {
                    await DbaXReaderStream.WriteAsync(
                        () => client.QueryReaderAsync(ConnectionString, Query, parameters, cancellationToken: CancelToken),
                        ReturnType, WriteObjectAndWait, CancelToken).ConfigureAwait(false);
                }
                break;
            case DbaXProvider.SQLite:
                using (var client = ConfigureClient(new DBAClientX.SQLite { ReturnType = ReturnType }))
                {
                    var connectionString = DbaXProviderHelpers.GetValidatedSQLiteConnectionString(ConnectionString);
                    await DbaXReaderStream.WriteAsync(
                        () => client.QueryReaderWithConnectionStringAsync(connectionString, Query, parameters, cancellationToken: CancelToken),
                        ReturnType, WriteObjectAndWait, CancelToken).ConfigureAwait(false);
                }
                break;
            default:
                throw new PSArgumentException($"Provider '{Provider}' is not supported.", nameof(Provider));
        }
#endif
    }

    private bool RequiresBufferedAggregate()
        => ReturnType == ReturnType.DataTable || ReturnType == ReturnType.DataSet;

    private T ConfigureClient<T>(T client) where T : DatabaseClientBase
    {
        PowerShellHelpers.ApplyQueryTimeout(client, QueryTimeout, MyInvocation.BoundParameters.ContainsKey(nameof(QueryTimeout)));
        return PowerShellHelpers.WriteProviderMessagesToVerbose(client, WriteVerbose);
    }
}
