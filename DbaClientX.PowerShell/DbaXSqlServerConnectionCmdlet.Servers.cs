namespace DBAClientX.PowerShell;

public abstract partial class DbaXSqlServerConnectionCmdlet
{
    /// <summary>Creates the client each server runs on. Tests replace it.</summary>
    internal static Func<DBAClientX.SqlServer> ConnectionClientFactory { get; set; } = () => new DBAClientX.SqlServer();

    /// <summary>
    /// Runs an action against each server with a client configured to sign in to it. A failure on one server is
    /// reported against that server and the rest still run, unless the error action is Stop.
    /// </summary>
    /// <param name="servers">Servers to run against.</param>
    /// <param name="database">Database to use, or null to keep each connection's own.</param>
    /// <param name="errorId">Error identifier prefix for failures.</param>
    /// <param name="action">Receives the client, the resolved connection and its connection string.</param>
    private protected async Task ForEachServerAsync(
        IEnumerable<SqlServerConnectionSettings> servers,
        string? database,
        string errorId,
        Func<DBAClientX.SqlServer, SqlServerConnectionSettings, string, Task> action)
    {
        var errorAction = this.ResolveErrorAction();
        foreach (var server in servers)
        {
            CancelToken.ThrowIfCancellationRequested();
            try
            {
                var connection = ResolveConnection(server, database);
                var connectionString = connection.BuildConnectionString();
                using var client = connection.ApplyTo(ConnectionClientFactory());
                await action(client, connection, connectionString).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not PipelineStoppedException
                && !(ex is OperationCanceledException && CancelToken.IsCancellationRequested))
            {
                PowerShellHelpers.ReportExecutionError(this, ex, errorAction, errorId, server?.ToString());
            }
        }
    }

    /// <summary>
    /// Creates a client for a connection string. Without connection parameters the string is used exactly as given;
    /// with them, they are applied on top of it.
    /// </summary>
    private protected DBAClientX.SqlServer CreateClient(string connectionString, out string effectiveConnectionString)
    {
        if (!HasSqlServerConnectionParameters())
        {
            effectiveConnectionString = connectionString;
            return ConnectionClientFactory();
        }

        var connection = ResolveConnection(connectionString);
        effectiveConnectionString = connection.BuildConnectionString();
        return connection.ApplyTo(ConnectionClientFactory());
    }

    /// <summary>Writes each item with a SqlInstance property naming the server it came from.</summary>
    private protected void WriteLabeled(SqlServerConnectionSettings connection, object? result)
    {
        if (result is null)
        {
            return;
        }

        var items = result is string ? null : LanguagePrimitives.GetEnumerable(result);
        foreach (var item in items?.Cast<object?>() ?? new[] { result })
        {
            if (item is null)
            {
                continue;
            }

            var output = PSObject.AsPSObject(item);
            output.Properties.Remove("SqlInstance");
            output.Properties.Add(new PSNoteProperty("SqlInstance", connection.ToString()));
            WriteObject(output);
        }
    }
}
