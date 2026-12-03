namespace DBAClientX.PowerShell;

/// <summary>Runs DBCC CHECKDB against SQL Server databases.</summary>
/// <para>Returns one result per database with the issue count, the first issues found and how long the check took. No repair option is ever used. CHECKDB can use substantial CPU, I/O and tempdb space, so schedule it as you would any integrity check.</para>
/// <para>Issue messages are left out unless -IncludeMessage is set, because they can contain data values.</para>
/// <example>
/// <summary>Check one database.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Test-DbaXDatabaseIntegrity -SqlInstance sql01 -Database AppDb</code>
/// <para>Succeeded is true when CHECKDB reported no issues.</para>
/// </example>
/// <example>
/// <summary>Run a faster physical-only check on several servers.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>'sql01', 'sql02' | Test-DbaXDatabaseIntegrity -Database AppDb -PhysicalOnly</code>
/// <para>Physical-only checks read every page but skip logical consistency checks.</para>
/// </example>
[Cmdlet(VerbsDiagnostic.Test, "DbaXDatabaseIntegrity")]
[OutputType(typeof(SqlServerIntegrityCheckResult))]
public sealed class CmdletTestDbaXDatabaseIntegrity : DbaXSqlServerOperationCmdlet
{
    /// <summary>Databases to check.</summary>
    [Parameter(Mandatory = true, Position = 1, ValueFromPipelineByPropertyName = true)]
    [Alias("TargetDatabaseName", "Name")]
    [ValidateNotNullOrEmpty]
    public string[] Database { get; set; } = Array.Empty<string>();

    /// <summary>Runs CHECKDB WITH PHYSICAL_ONLY.</summary>
    [Parameter]
    public SwitchParameter PhysicalOnly { get; set; }

    /// <summary>Includes the text of each issue CHECKDB reports.</summary>
    [Parameter]
    public SwitchParameter IncludeMessage { get; set; }

    /// <summary>Most issues to return for each database. Defaults to 1000; the issue count is always complete.</summary>
    [Parameter]
    [ValidateRange(1, int.MaxValue)]
    public int MaxIssues { get; set; } = 1000;

    private protected override string ErrorIdPrefix => "TestDbaXDatabaseIntegrity";

    /// <summary>Checks each database on each server.</summary>
    protected override async Task ProcessRecordAsync()
    {
        var options = new SqlServerIntegrityCheckOptions
        {
            PhysicalOnly = PhysicalOnly.IsPresent,
            IncludeDiagnosticMessages = IncludeMessage.IsPresent,
            MaxIssues = MaxIssues
        };
        foreach (var server in Server)
        {
            if (!TryBuildConnectionString(server, out var connectionString))
            {
                continue;
            }

            using var client = CreateClient(server);
            foreach (var database in Database)
            {
                await RunAsync($"{server}: {database}", async () =>
                {
                    var result = await client.CheckDatabaseIntegrityAsync(connectionString, database, options,
                        CommandTimeout, CancelToken).ConfigureAwait(false);
                    WriteResult(server, result);
                }).ConfigureAwait(false);
            }
        }
    }
}
