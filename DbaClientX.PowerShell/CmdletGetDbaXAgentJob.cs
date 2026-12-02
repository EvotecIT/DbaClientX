using DBAClientX.SqlServerManagement;

namespace DBAClientX.PowerShell;

/// <summary>Gets SQL Server Agent jobs from one or more servers.</summary>
/// <para>Reads job definitions from msdb. Use Get-DbaXSqlServerManagement -Type AgentJobStep or AgentSchedule for steps and schedules.</para>
/// <example>
/// <summary>List the Agent jobs on two servers.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Get-DbaXAgentJob -Server sql01, sql02</code>
/// <para>Returns every job on both servers, each with a SqlInstance property.</para>
/// </example>
/// <example>
/// <summary>Find enabled backup jobs.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Get-DbaXAgentJob -Server sql01 -Name '*backup*' -ExcludeDisabled</code>
/// <para>Matches job names with wildcards and leaves out disabled jobs.</para>
/// </example>
[Cmdlet(VerbsCommon.Get, "DbaXAgentJob")]
[OutputType(typeof(SqlServerAgentJobInfo))]
public sealed class CmdletGetDbaXAgentJob : DbaXSqlServerInventoryCmdlet
{
    /// <summary>Job names to return. Wildcards are allowed. When omitted, every job is returned.</summary>
    [Parameter]
    [Alias("Job")]
    [ValidateNotNullOrEmpty]
    public string[]? Name { get; set; }

    /// <summary>Leaves out disabled jobs.</summary>
    [Parameter]
    public SwitchParameter ExcludeDisabled { get; set; }

    private protected override string ErrorIdPrefix => "GetDbaXAgentJob";

    private protected override string[]? Names => Name;

    private protected override IEnumerable<object> Read(DBAClientX.SqlServer client, string connectionString, string? name)
        => client.GetSqlServerAgentJobs(connectionString, name, includeDisabled: !ExcludeDisabled.IsPresent);

    private protected override string GetName(object item) => ((SqlServerAgentJobInfo)item).Name;
}
