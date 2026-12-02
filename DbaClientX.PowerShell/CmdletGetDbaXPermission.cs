using DBAClientX.SqlServerManagement;

namespace DBAClientX.PowerShell;

/// <summary>Gets explicit permissions granted or denied on a SQL Server.</summary>
/// <para>Returns server-level permissions and the permissions in one database. Role membership is not expanded; use Get-DbaXSqlServerManagement -Type RoleMembership for it.</para>
/// <example>
/// <summary>List the permissions in a database.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Get-DbaXPermission -Server sql01 -Database AppDb</code>
/// <para>Returns server-level permissions and the permissions granted or denied in AppDb.</para>
/// </example>
/// <example>
/// <summary>Show what one principal was granted.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Get-DbaXPermission -Server sql01 -Database AppDb -Principal 'app_reader'</code>
/// <para>Returns only the permissions held by app_reader.</para>
/// </example>
[Cmdlet(VerbsCommon.Get, "DbaXPermission")]
[OutputType(typeof(SqlServerPermissionInfo))]
public sealed class CmdletGetDbaXPermission : DbaXSqlServerInventoryCmdlet
{
    /// <summary>Database to read database permissions from. When omitted, the connection's database is used, or master.</summary>
    [Parameter]
    [ValidateNotNullOrEmpty]
    public string? Database { get; set; }

    /// <summary>Grantees to return permissions for. Wildcards are allowed. When omitted, every grantee is returned.</summary>
    [Parameter]
    [Alias("Grantee")]
    [ValidateNotNullOrEmpty]
    public string[]? Principal { get; set; }

    private protected override string ErrorIdPrefix => "GetDbaXPermission";

    private protected override string? TargetDatabase => Database;

    private protected override string[]? Names => Principal;

    private protected override IEnumerable<object> Read(DBAClientX.SqlServer client, string connectionString, string? name)
        => client.GetSqlServerPermissions(connectionString, name);

    private protected override string GetName(object item) => ((SqlServerPermissionInfo)item).GranteeName;
}
