using DBAClientX.SqlServerManagement;

namespace DBAClientX.PowerShell;

/// <summary>Gets SQL Server-specific management metadata without requiring SQL Server Management Objects.</summary>
/// <para>Returns SQL Server Agent, security, dependency, scripting, copy-plan, export-plan, inventory, instance property, and configuration metadata using native SQL Server catalog queries.</para>
/// <example>
/// <summary>List SQL Server Agent jobs.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Get-DbaXSqlServerManagement -Type AgentJob -ConnectionString 'Server=.;Database=msdb;Integrated Security=True;Encrypt=True;TrustServerCertificate=True'</code>
/// <para>Lists SQL Server Agent jobs visible through the supplied connection.</para>
/// </example>
/// <example>
/// <summary>List database principals.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Get-DbaXSqlServerManagement -Type DatabasePrincipal -ConnectionString 'Server=.;Database=AppDb;Integrated Security=True;Encrypt=True;TrustServerCertificate=True'</code>
/// <para>Lists database principals in the current database.</para>
/// </example>
/// <example>
/// <summary>Review database scripts and their dependencies.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>$plan = Get-DbaXSqlServerManagement -Type ExportPlan -ConnectionString 'Server=.;Database=AppDb;Integrated Security=True;Encrypt=True;TrustServerCertificate=True'
/// $plan.Issues
/// $plan.OrderedScripts | Select-Object Id, ContentFingerprint</code>
/// <para>Captures immutable scripts and database permission metadata. Requires database VIEW DEFINITION and SELECT on sys.sql_expression_dependencies; review issues and limitations before using scripts. Does not execute DDL or create a complete migration or security deployment.</para>
/// </example>
[Cmdlet(VerbsCommon.Get, "DbaXSqlServerManagement", DefaultParameterSetName = "ConnectionString")]
[CmdletBinding()]
public sealed class CmdletGetDbaXSqlServerManagement : DbaXSqlServerConnectionCmdlet
{
    /// <summary>Selects the SQL Server management metadata type to return.</summary>
    [Parameter(Mandatory = true, Position = 0)]
    public DbaXSqlServerManagementType Type { get; set; }

    /// <summary>Specifies a SQL Server connection string.</summary>
    [Parameter(Mandatory = true, Position = 1, ParameterSetName = "ConnectionString")]
    [ValidateNotNullOrEmpty]
    public string ConnectionString { get; set; } = string.Empty;

    /// <summary>
    /// One or more SQL Server instances: names, connection strings, or connections from New-DbaXConnection. Results
    /// carry a SqlInstance property naming their server.
    /// </summary>
    [Parameter(Mandatory = true, Position = 1, ParameterSetName = "Server", ValueFromPipeline = true, ValueFromPipelineByPropertyName = true)]
    [Alias("SqlInstance", "Instance", "DBServer")]
    [ValidateNotNullOrEmpty]
    public SqlServerConnectionSettings[] Server { get; set; } = Array.Empty<SqlServerConnectionSettings>();

    /// <summary>Database to read database-level metadata from. When omitted, the connection's database is used.</summary>
    [Parameter(ParameterSetName = "Server")]
    [ValidateNotNullOrEmpty]
    public string? Database { get; set; }

    /// <summary>Optional name filter used by Agent jobs, principals, instance properties, and configurations.</summary>
    [Parameter(Mandatory = false)]
    public string? Name { get; set; }

    /// <summary>Optional schema filter used by dependency, scripting, and copy-plan metadata.</summary>
    [Parameter(Mandatory = false)]
    public string? Schema { get; set; }

    /// <summary>Source table name for table copy plans.</summary>
    [Parameter(Mandatory = false)]
    public string? Table { get; set; }

    /// <summary>Destination schema name for table copy plans.</summary>
    [Parameter(Mandatory = false)]
    public string? DestinationSchema { get; set; }

    /// <summary>Destination table name for table copy plans.</summary>
    [Parameter(Mandatory = false)]
    public string? DestinationTable { get; set; }

    /// <summary>Optional role name filter for role membership metadata.</summary>
    [Parameter(Mandatory = false)]
    public string? RoleName { get; set; }

    /// <summary>Optional member name filter for role membership metadata.</summary>
    [Parameter(Mandatory = false)]
    public string? MemberName { get; set; }

    /// <summary>Optional grantee principal name filter for permission metadata.</summary>
    [Parameter(Mandatory = false)]
    public string? PrincipalName { get; set; }

    /// <summary>Includes disabled SQL Server Agent jobs or schedules where applicable.</summary>
    [Parameter(Mandatory = false)]
    public SwitchParameter IncludeDisabled { get; set; }

    /// <summary>Includes system principals where applicable.</summary>
    [Parameter(Mandatory = false)]
    public SwitchParameter IncludeSystem { get; set; }

    /// <summary>Includes advanced SQL Server configuration values.</summary>
    [Parameter(Mandatory = false)]
    public SwitchParameter IncludeAdvanced { get; set; }

    /// <summary>Processes the SQL Server management metadata request.</summary>
    protected override async Task ProcessRecordAsync()
    {
        await Task.Yield();
        if (ParameterSetName == "ConnectionString")
        {
            using var client = CreateClient(ConnectionString, out var connectionString);
            WriteObject(GetMetadata(client, connectionString), enumerateCollection: true);
            return;
        }

        await ForEachServerAsync(Server, Database, "GetDbaXSqlServerManagement", (client, connection, connectionString) =>
        {
            WriteLabeled(connection, GetMetadata(client, connectionString));
            return Task.CompletedTask;
        }).ConfigureAwait(false);
    }

    private object GetMetadata(DBAClientX.SqlServer client, string connectionString)
    {
        return Type switch
        {
            DbaXSqlServerManagementType.AgentJob => client.GetSqlServerAgentJobs(connectionString, Name, IncludeDisabled.IsPresent),
            DbaXSqlServerManagementType.AgentJobStep => client.GetSqlServerAgentJobSteps(connectionString, Name),
            DbaXSqlServerManagementType.AgentSchedule => client.GetSqlServerAgentSchedules(connectionString, Name, IncludeDisabled.IsPresent),
            DbaXSqlServerManagementType.ServerPrincipal => client.GetSqlServerServerPrincipals(connectionString, Name, IncludeSystem.IsPresent),
            DbaXSqlServerManagementType.DatabasePrincipal => client.GetSqlServerDatabasePrincipals(connectionString, Name, IncludeSystem.IsPresent),
            DbaXSqlServerManagementType.RoleMembership => client.GetSqlServerRoleMemberships(connectionString, RoleName, MemberName),
            DbaXSqlServerManagementType.Permission => client.GetSqlServerPermissions(connectionString, PrincipalName),
            DbaXSqlServerManagementType.InstanceProperty => client.GetSqlServerInstanceProperties(connectionString, Name),
            DbaXSqlServerManagementType.Configuration => client.GetSqlServerConfigurations(connectionString, Name, IncludeAdvanced.IsPresent),
            DbaXSqlServerManagementType.Dependency => client.GetSqlServerDependencies(connectionString, Schema, Name),
            DbaXSqlServerManagementType.ModuleScript => client.GetSqlServerModuleScripts(connectionString, Schema, Name),
            DbaXSqlServerManagementType.TableScript => client.GetSqlServerTableScripts(connectionString, Schema, Name),
            DbaXSqlServerManagementType.TableCopyPlan => GetTableCopyPlan(client, connectionString),
            DbaXSqlServerManagementType.Inventory => client.GetSqlServerInventory(connectionString, IncludeSystem.IsPresent, IncludeAdvanced.IsPresent, IncludeDisabled.IsPresent),
            DbaXSqlServerManagementType.ExportPlan => client.GetSqlServerExportPlan(connectionString, Schema, Name),
            _ => throw new NotSupportedException($"SQL Server management type '{Type}' is not supported.")
        };
    }

    private SqlServerTableCopyPlan GetTableCopyPlan(DBAClientX.SqlServer client, string connectionString)
    {
        string schema = Schema ?? "dbo";
        string table = Table ?? Name ?? throw new PSArgumentException("Table or Name is required for TableCopyPlan.", nameof(Table));
        return client.GetSqlServerTableCopyPlan(connectionString, schema, table, DestinationSchema, DestinationTable);
    }
}
