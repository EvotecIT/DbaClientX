using DBAClientX.SqlServerManagement;

namespace DBAClientX.PowerShell;

/// <summary>Gets the users of a SQL Server database.</summary>
/// <para>Returns database principals that are users. Database and application roles are left out; use Get-DbaXSqlServerManagement -Type DatabasePrincipal for them.</para>
/// <example>
/// <summary>List the users of a database.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Get-DbaXDatabaseUser -Server sql01 -Database AppDb</code>
/// <para>Returns the users of AppDb, without dbo, guest, INFORMATION_SCHEMA and sys.</para>
/// </example>
/// <example>
/// <summary>Find users without a login.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Get-DbaXDatabaseUser -Server sql01 -Database AppDb | Where-Object AuthenticationType -eq 'NONE'</code>
/// <para>Lists users that have no login, such as users created WITHOUT LOGIN.</para>
/// </example>
[Cmdlet(VerbsCommon.Get, "DbaXDatabaseUser")]
[OutputType(typeof(SqlServerPrincipalInfo))]
public sealed class CmdletGetDbaXDatabaseUser : DbaXSqlServerInventoryCmdlet
{
    /// <summary>Database to read users from. When omitted, the connection's database is used, or master.</summary>
    [Parameter]
    [ValidateNotNullOrEmpty]
    public string? Database { get; set; }

    /// <summary>User names to return. Wildcards are allowed. When omitted, every user is returned.</summary>
    [Parameter]
    [Alias("User")]
    [ValidateNotNullOrEmpty]
    public string[]? Name { get; set; }

    /// <summary>Includes dbo, guest, INFORMATION_SCHEMA and sys.</summary>
    [Parameter]
    public SwitchParameter IncludeSystem { get; set; }

    private protected override string ErrorIdPrefix => "GetDbaXDatabaseUser";

    private protected override string? TargetDatabase => Database;

    private protected override string[]? Names => Name;

    private protected override IEnumerable<object> Read(DBAClientX.SqlServer client, string connectionString, string? name)
        => client.GetSqlServerDatabaseUsers(connectionString, name, IncludeSystem.IsPresent);

    private protected override string GetName(object item) => ((SqlServerPrincipalInfo)item).Name;
}
