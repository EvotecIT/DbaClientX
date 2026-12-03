using DBAClientX.SqlServerMonitoring;
using Microsoft.Data.SqlClient;

namespace DBAClientX.PowerShell;

/// <summary>Collects a SQL Server monitoring snapshot through the DbaClientX SQL Server provider.</summary>
/// <example>
/// <summary>Collect baseline monitoring data.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Get-DbaXSqlServerMonitoring -Server . -Database master -TrustServerCertificate</code>
/// <para>Returns a typed monitoring snapshot for the local SQL Server instance.</para>
/// </example>
[Cmdlet(VerbsCommon.Get, "DbaXSqlServerMonitoring")]
[CmdletBinding()]
public sealed class CmdletGetDbaXSqlServerMonitoring : DbaXSqlServerConnectionCmdlet
{
    /// <summary>SQL Server instance: a name, a connection string, or a connection from New-DbaXConnection.</summary>
    [Parameter(Mandatory = true, ValueFromPipeline = true, ValueFromPipelineByPropertyName = true)]
    [Alias("SqlInstance", "Instance")]
    [ValidateNotNull]
    public SqlServerConnectionSettings Server { get; set; } = null!;

    /// <summary>
    /// Database used for connection-level checks. When omitted, the database named by the connection is used, or master.
    /// </summary>
    [Parameter(Mandatory = false)]
    public string Database { get; set; } = "master";

    /// <summary>Monitoring areas to collect.</summary>
    [Parameter(Mandatory = false)]
    public SqlServerMonitoringScope Scope { get; set; } = SqlServerMonitoringScope.Baseline;

    /// <summary>Includes system databases in database-level collectors.</summary>
    [Parameter(Mandatory = false)]
    public SwitchParameter IncludeSystemDatabases { get; set; }

    /// <summary>Includes disabled SQL Server Agent jobs.</summary>
    [Parameter(Mandatory = false)]
    public SwitchParameter IncludeDisabledAgentJobs { get; set; }

    /// <summary>Maximum age in hours for full backups before status is considered overdue.</summary>
    [Parameter(Mandatory = false)]
    public double? MaxFullBackupAgeHours { get; set; }

    /// <summary>Maximum age in hours for differential backups before status is considered overdue.</summary>
    [Parameter(Mandatory = false)]
    public double? MaxDifferentialBackupAgeHours { get; set; }

    /// <summary>Maximum age in minutes for log backups before status is considered overdue.</summary>
    [Parameter(Mandatory = false)]
    public double? MaxLogBackupAgeMinutes { get; set; }

    /// <summary>Maximum age in days for last known good CHECKDB before status is considered overdue.</summary>
    [Parameter(Mandatory = false)]
    public double? MaxCheckDbAgeDays { get; set; }

    /// <summary>Maximum cumulative wait percentage to include in wait statistics.</summary>
    [Parameter(Mandatory = false)]
    public decimal WaitStatisticThresholdPercent { get; set; } = 95m;

    /// <summary>Maximum retained indexes when collecting index usage; additional visible indexes set IsTruncated.</summary>
    [Parameter(Mandatory = false)]
    [ValidateRange(1, 10000)]
    public int MaximumIndexUsageRows { get; set; } = 500;

    private protected override string? DefaultApplicationName => "DbaClientX.PowerShell";

    /// <inheritdoc />
    protected override async Task ProcessRecordAsync()
    {
        // -Database wins when passed. Otherwise the database named by the connection or its connection string is
        // kept, and master is used only when neither names one.
        var connection = ResolveConnection(Server, MyInvocation.BoundParameters.ContainsKey(nameof(Database)) ? Database : null);
        var target = new SqlServerMonitoringTarget
        {
            ServerOrInstance = connection.ToString(),
            Database = new SqlConnectionStringBuilder(connection.BuildConnectionString()).InitialCatalog,
            Connection = connection
        };

        var options = new SqlServerMonitoringOptions
        {
            Scope = Scope,
            IncludeSystemDatabases = IncludeSystemDatabases.IsPresent,
            IncludeDisabledAgentJobs = IncludeDisabledAgentJobs.IsPresent,
            WaitStatisticThresholdPercent = WaitStatisticThresholdPercent,
            MaximumIndexUsageRows = MaximumIndexUsageRows
        };

        if (MaxFullBackupAgeHours.HasValue)
        {
            options.MaxFullBackupAge = TimeSpan.FromHours(MaxFullBackupAgeHours.Value);
        }

        if (MaxDifferentialBackupAgeHours.HasValue)
        {
            options.MaxDifferentialBackupAge = TimeSpan.FromHours(MaxDifferentialBackupAgeHours.Value);
        }

        if (MaxLogBackupAgeMinutes.HasValue)
        {
            options.MaxLogBackupAge = TimeSpan.FromMinutes(MaxLogBackupAgeMinutes.Value);
        }

        if (MaxCheckDbAgeDays.HasValue)
        {
            options.MaxCheckDbAge = TimeSpan.FromDays(MaxCheckDbAgeDays.Value);
        }

        using var client = connection.ApplyTo(new DBAClientX.SqlServer());
        WriteObject(await client.GetMonitoringSnapshotAsync(target, options, CancelToken).ConfigureAwait(false));
    }
}
