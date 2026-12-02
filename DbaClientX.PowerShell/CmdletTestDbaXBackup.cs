namespace DBAClientX.PowerShell;

/// <summary>Verifies SQL Server backup files and returns their headers.</summary>
/// <para>Runs RESTORE VERIFYONLY WITH CHECKSUM against each file and reads its backup header. A verified file is readable and its checksums are valid; this is not a test restore and does not check database integrity. Use Restore-DbaXDatabase and Test-DbaXDatabaseIntegrity for that.</para>
/// <para>Paths are resolved on the SQL Server host.</para>
/// <example>
/// <summary>Verify a backup file.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Test-DbaXBackup -SqlInstance sql01 -Path 'D:\Backups\AppDb.bak'</code>
/// <para>Returns the database name, backup type, copy-only flag and backup set identity once the file verifies.</para>
/// </example>
[Cmdlet(VerbsDiagnostic.Test, "DbaXBackup")]
[OutputType(typeof(SqlServerDiskBackupHeader))]
public sealed class CmdletTestDbaXBackup : DbaXSqlServerOperationCmdlet
{
    /// <summary>Backup files, as seen by the SQL Server service account.</summary>
    [Parameter(Mandatory = true, Position = 1, ValueFromPipelineByPropertyName = true)]
    [Alias("ServerBackupPath", "FullName")]
    [ValidateNotNullOrEmpty]
    public string[] Path { get; set; } = Array.Empty<string>();

    private protected override string ErrorIdPrefix => "TestDbaXBackup";

    /// <summary>Verifies each file on each server.</summary>
    protected override async Task ProcessRecordAsync()
    {
        foreach (var server in Server)
        {
            if (!TryBuildConnectionString(server, out var connectionString))
            {
                continue;
            }

            using var client = SqlServerFactory();
            foreach (var path in Path)
            {
                await RunAsync($"{server}: {path}", async () =>
                {
                    await client.VerifyDiskBackupAsync(connectionString, path, CommandTimeout, CancelToken).ConfigureAwait(false);
                    var header = await client.ReadDiskBackupHeaderAsync(connectionString, path, CommandTimeout, CancelToken).ConfigureAwait(false);
                    var output = PSObject.AsPSObject(header);
                    output.Properties.Add(new PSNoteProperty("ServerBackupPath", path));
                    output.Properties.Add(new PSNoteProperty("Verified", true));
                    WriteResult(server, output);
                }).ConfigureAwait(false);
            }
        }
    }
}
