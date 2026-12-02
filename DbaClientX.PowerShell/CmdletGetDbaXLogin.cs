using DBAClientX.SqlServerManagement;

namespace DBAClientX.PowerShell;

/// <summary>Gets SQL Server logins from one or more servers.</summary>
/// <para>Returns server principals that can sign in: SQL logins, Windows logins and groups, Microsoft Entra logins, and certificate or key mapped logins. Server roles are left out; use Get-DbaXSqlServerManagement -Type ServerPrincipal for them.</para>
/// <example>
/// <summary>List the logins on a server.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Get-DbaXLogin -Server sql01</code>
/// <para>Returns the logins, without the ## certificate-mapped system logins.</para>
/// </example>
/// <example>
/// <summary>Find disabled SQL logins across servers.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>'sql01', 'sql02' | Get-DbaXLogin | Where-Object { $_.IsDisabled -and $_.Type -eq 'S' }</code>
/// <para>Each result carries a SqlInstance property naming its server.</para>
/// </example>
[Cmdlet(VerbsCommon.Get, "DbaXLogin")]
[OutputType(typeof(SqlServerPrincipalInfo))]
public sealed class CmdletGetDbaXLogin : DbaXSqlServerInventoryCmdlet
{
    /// <summary>Login names to return. Wildcards are allowed. When omitted, every login is returned.</summary>
    [Parameter]
    [Alias("Login")]
    [ValidateNotNullOrEmpty]
    public string[]? Name { get; set; }

    /// <summary>Includes certificate-mapped system logins such as ##MS_PolicyEventProcessingLogin##.</summary>
    [Parameter]
    public SwitchParameter IncludeSystem { get; set; }

    private protected override string ErrorIdPrefix => "GetDbaXLogin";

    private protected override string[]? Names => Name;

    private protected override IEnumerable<object> Read(DBAClientX.SqlServer client, string connectionString, string? name)
        => client.GetSqlServerLogins(connectionString, name, IncludeSystem.IsPresent);

    private protected override string GetName(object item) => ((SqlServerPrincipalInfo)item).Name;
}
