using System.Diagnostics;
using System.Data.Common;
using DBAClientX.Invoker;

namespace DBAClientX.PowerShell;

/// <summary>Validates and optionally pings a DbaClientX provider connection string or SQL Server instance.</summary>
/// <example>
/// <summary>Test a SQL Server connection string.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Test-DbaXConnection -Provider SqlServer -ConnectionString 'Server=.;Database=master;Integrated Security=True;Encrypt=True;TrustServerCertificate=True' -Detailed</code>
/// <para>Returns validation and ping details for the supplied SQL Server connection string.</para>
/// </example>
/// <example>
/// <summary>Test several SQL Server instances.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>'sql01', 'sql02' | Test-DbaXConnection -TrustServerCertificate -Detailed | Format-Table SqlInstance, Succeeded, PingError</code>
/// <para>Connects to each instance and reports one result per server.</para>
/// </example>
[Cmdlet(VerbsDiagnostic.Test, "DbaXConnection", DefaultParameterSetName = "ConnectionString")]
[CmdletBinding()]
public sealed class CmdletTestDbaXConnection : DbaXSqlServerConnectionCmdlet
{
    /// <summary>Database provider used to validate the connection string.</summary>
    [Parameter(Mandatory = true, Position = 0, ParameterSetName = "ConnectionString")]
    public DbaXProvider Provider { get; set; }

    /// <summary>Provider connection string, or a SQLite database path.</summary>
    [Parameter(Mandatory = true, Position = 1, ParameterSetName = "ConnectionString")]
    [ValidateNotNullOrEmpty]
    public string ConnectionString { get; set; } = string.Empty;

    /// <summary>
    /// One or more SQL Server instances: names, connection strings, or connections from New-DbaXConnection.
    /// </summary>
    [Parameter(Mandatory = true, Position = 0, ParameterSetName = "Server", ValueFromPipeline = true, ValueFromPipelineByPropertyName = true)]
    [Alias("SqlInstance", "Instance", "DBServer")]
    [ValidateNotNullOrEmpty]
    public SqlServerConnectionSettings[] Server { get; set; } = Array.Empty<SqlServerConnectionSettings>();

    /// <summary>Database to connect to. When omitted, the connection's database is used, or master.</summary>
    [Parameter(ParameterSetName = "Server")]
    [ValidateNotNullOrEmpty]
    public string? Database { get; set; }

    /// <summary>Only validate connection-string shape and skip opening a provider connection.</summary>
    [Parameter(Mandatory = false)]
    public SwitchParameter SkipPing { get; set; }

    /// <summary>Return a detailed result object instead of a Boolean.</summary>
    [Parameter(Mandatory = false)]
    public SwitchParameter Detailed { get; set; }

    /// <inheritdoc />
    protected override Task ProcessRecordAsync()
    {
        if (ParameterSetName == "Server")
        {
            var errorAction = this.ResolveErrorAction();
            foreach (var server in Server)
            {
                SqlServerConnectionSettings connection;
                string connectionString;
                try
                {
                    connection = ResolveConnection(server, Database);
                    connectionString = connection.BuildConnectionString();
                }
                catch (Exception ex) when (ex is not PipelineStoppedException)
                {
                    // Settings that cannot form a connection string are reported for that server; the rest are tested.
                    PowerShellHelpers.ReportExecutionError(this, ex, errorAction, "TestDbaXConnection", server?.ToString());
                    continue;
                }

                Test(DbaXProvider.SqlServer, connectionString, connection);
            }

            return Task.CompletedTask;
        }

        if (!HasSqlServerConnectionParameters())
        {
            // The connection string is tested as given, so a malformed one is reported rather than thrown.
            Test(Provider, ConnectionString, connection: null);
            return Task.CompletedTask;
        }

        if (Provider != DbaXProvider.SqlServer)
        {
            throw new PSArgumentException("Sign-in and connection parameters apply to SQL Server only. Put them in the connection string for other providers.");
        }

        SqlServerConnectionSettings resolved;
        string resolvedConnectionString;
        try
        {
            resolved = ResolveConnection(ConnectionString);
            resolvedConnectionString = resolved.BuildConnectionString();
        }
        catch (ArgumentException ex)
        {
            // Settings that cannot form a connection string fail validation, as a malformed string does.
            Test(Provider, ConnectionString, connection: null, constructionError: ex.Message);
            return Task.CompletedTask;
        }

        Test(Provider, resolvedConnectionString, resolved);
        return Task.CompletedTask;
    }

    private void Test(DbaXProvider provider, string connectionString, SqlServerConnectionSettings? connection, string? constructionError = null)
    {
        var alias = DbaXProviderHelpers.GetAlias(provider);
        var validationConnectionString = provider == DbaXProvider.SQLite
            ? DbaXProviderHelpers.GetSQLiteConnectionString(connectionString)
            : connectionString;
        var validation = DbaConnectionFactory.Validate(
            alias,
            validationConnectionString);
        string? providerParseError = null;
        var providerParsed = validation.ShapeValid
            && DbaXProviderHelpers.TryParseConnectionString(provider, validationConnectionString, out providerParseError);
        if (constructionError is not null)
        {
            providerParsed = false;
            providerParseError = constructionError;
        }

        var connectionStringValid = validation.PolicyValid && providerParsed;

        var pingSucceeded = false;
        object? pingResult = null;
        string? pingError = null;
        var stopwatch = new Stopwatch();
        if (connectionStringValid && !SkipPing.IsPresent)
        {
            try
            {
                stopwatch.Start();
                pingResult = connection is null
                    ? DbaXProviderHelpers.ExecutePing(provider, connectionString)
                    : PingSqlServer(connection, connectionString);
                stopwatch.Stop();
                pingSucceeded = true;
            }
            catch (Exception ex) when (ex is DbaQueryExecutionException or DbException or InvalidOperationException or TimeoutException or ArgumentException)
            {
                stopwatch.Stop();
                pingError = PowerShellHelpers.GetSafeErrorMessage(ex, redactProviderMessages: PowerShellHelpers.ShouldRedactProviderMessages(this));
            }
        }

        var succeeded = connectionStringValid && (SkipPing.IsPresent || pingSucceeded);
        if (!Detailed.IsPresent)
        {
            WriteObject(succeeded);
            return;
        }

        var result = new PSObject(new
        {
            Provider = provider,
            ShapeValid = validation.ShapeValid,
            PolicyValid = validation.PolicyValid,
            ProviderParsed = providerParsed,
            ConnectionStringValid = connectionStringValid,
            ValidationCode = validation.Code.ToString(),
            ValidationMessage = validation.PolicyValid ? providerParseError : DbaConnectionFactory.ToUserMessage(validation),
            PingAttempted = connectionStringValid && !SkipPing.IsPresent,
            PingSucceeded = pingSucceeded,
            PingResult = pingResult,
            PingError = pingError,
            ElapsedMilliseconds = Math.Round(stopwatch.Elapsed.TotalMilliseconds, 2),
            Succeeded = succeeded
        });
        if (ParameterSetName == "Server" && connection is not null)
        {
            result.Properties.Add(new PSNoteProperty("SqlInstance", connection.ToString()));
        }

        WriteObject(result);
    }

    private static object? PingSqlServer(SqlServerConnectionSettings connection, string connectionString)
    {
        using var client = connection.ApplyTo(ConnectionClientFactory());
        return client.ExecuteScalar(connectionString, "SELECT 1");
    }
}
