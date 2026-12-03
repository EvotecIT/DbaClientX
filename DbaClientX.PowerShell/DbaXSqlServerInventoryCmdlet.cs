namespace DBAClientX.PowerShell;

/// <summary>
/// Base for the SQL Server inventory cmdlets such as Get-DbaXAgentJob and Get-DbaXLogin. They read the same metadata
/// as Get-DbaXSqlServerManagement, one type each, from one or more servers.
/// </summary>
public abstract class DbaXSqlServerInventoryCmdlet : DbaXSqlServerConnectionCmdlet
{
    /// <summary>
    /// One or more SQL Server instances: names, connection strings, or connections from New-DbaXConnection. Instance
    /// names, and objects with a SqlInstance property, can come from the pipeline. Results carry a SqlInstance
    /// property naming their server.
    /// </summary>
    [Parameter(Mandatory = true, Position = 0, ValueFromPipeline = true, ValueFromPipelineByPropertyName = true)]
    [Alias("SqlInstance", "Instance", "DBServer")]
    [ValidateNotNullOrEmpty]
    public SqlServerConnectionSettings[] Server { get; set; } = Array.Empty<SqlServerConnectionSettings>();

    /// <summary>Error identifier prefix for records this cmdlet writes.</summary>
    private protected abstract string ErrorIdPrefix { get; }

    /// <summary>Database to read from, or null to use the connection's own.</summary>
    private protected virtual string? TargetDatabase => null;

    /// <summary>Reads the items from one server.</summary>
    /// <param name="client">Client signed in to the server.</param>
    /// <param name="connectionString">Connection string for the server.</param>
    /// <param name="name">An exact name to read, or null to read every item.</param>
    private protected abstract IEnumerable<object> Read(DBAClientX.SqlServer client, string connectionString, string? name);

    /// <summary>Name of an item, matched against the names the caller asked for.</summary>
    private protected abstract string GetName(object item);

    /// <summary>Names the caller asked for. Wildcards are allowed.</summary>
    private protected abstract string[]? Names { get; }

    /// <inheritdoc />
    protected override async Task ProcessRecordAsync()
    {
        await Task.Yield();
        await ForEachServerAsync(Server, TargetDatabase, ErrorIdPrefix, (client, connection, connectionString) =>
        {
            foreach (var item in ReadMatching(client, connectionString))
            {
                WriteLabeled(connection, item);
            }

            return Task.CompletedTask;
        }).ConfigureAwait(false);
    }

    /// <summary>
    /// Reads every requested item: exact names are read one by one on the server, and wildcard patterns are matched
    /// against the full list.
    /// </summary>
    private IEnumerable<object> ReadMatching(DBAClientX.SqlServer client, string connectionString)
    {
        var names = Names;
        if (names is null || names.Length == 0)
        {
            return Read(client, connectionString, null);
        }

        if (names.Any(WildcardPattern.ContainsWildcardCharacters))
        {
            var patterns = names.Select(name => new WildcardPattern(name, WildcardOptions.IgnoreCase)).ToArray();
            return Read(client, connectionString, null).Where(item => patterns.Any(pattern => pattern.IsMatch(GetName(item))));
        }

        return names.Distinct(StringComparer.OrdinalIgnoreCase).SelectMany(name => Read(client, connectionString, name));
    }
}
