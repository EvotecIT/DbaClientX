using DBAClientX.SqlServerManagement;

namespace DBAClientX.PowerShell;

/// <summary>Gets SQL Server configuration options, as sp_configure shows them.</summary>
/// <para>Reads sys.configurations, advanced options included. Value is the configured value and ValueInUse the running one; they differ until RECONFIGURE runs or, for static options, until the service restarts.</para>
/// <example>
/// <summary>Compare memory settings across servers.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Get-DbaXSpConfigure -Server sql01, sql02 -Name 'max server memory*', 'min server memory*' |
///     Select-Object SqlInstance, Name, ValueInUse</code>
/// <para>Matches option names with wildcards.</para>
/// </example>
/// <example>
/// <summary>Find options waiting for RECONFIGURE or a restart.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Get-DbaXSpConfigure -Server sql01 | Where-Object { $_.Value -ne $_.ValueInUse }</code>
/// <para>Lists options whose configured value is not running yet.</para>
/// </example>
[Cmdlet(VerbsCommon.Get, "DbaXSpConfigure")]
[OutputType(typeof(SqlServerConfigurationInfo))]
public sealed class CmdletGetDbaXSpConfigure : DbaXSqlServerInventoryCmdlet
{
    /// <summary>Option names to return. Wildcards are allowed. When omitted, every option is returned.</summary>
    [Parameter]
    [Alias("Option")]
    [ValidateNotNullOrEmpty]
    public string[]? Name { get; set; }

    /// <summary>Leaves out advanced options.</summary>
    [Parameter]
    public SwitchParameter ExcludeAdvanced { get; set; }

    private protected override string ErrorIdPrefix => "GetDbaXSpConfigure";

    private protected override string[]? Names => Name;

    private protected override IEnumerable<object> Read(DBAClientX.SqlServer client, string connectionString, string? name)
        => client.GetSqlServerConfigurations(connectionString, name, includeAdvanced: !ExcludeAdvanced.IsPresent);

    private protected override string GetName(object item) => ((SqlServerConfigurationInfo)item).Name;
}
