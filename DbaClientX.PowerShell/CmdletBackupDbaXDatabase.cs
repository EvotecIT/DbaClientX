namespace DBAClientX.PowerShell;

/// <summary>Backs up SQL Server databases to new, verified disk files.</summary>
/// <para>Each backup goes to a new file with a generated name in a directory the SQL Server service can write to, uses CHECKSUM, and is verified with RESTORE VERIFYONLY before the result is returned. Existing files are never overwritten.</para>
/// <para>The path is resolved on the SQL Server host, not on the computer running PowerShell.</para>
/// <example>
/// <summary>Take a copy-only full backup.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Backup-DbaXDatabase -SqlInstance sql01 -Database AppDb -Path 'D:\Backups' -CopyOnly</code>
/// <para>Writes a copy-only full backup that does not change the differential base used by scheduled backups.</para>
/// </example>
/// <example>
/// <summary>Back up the same database on several servers and verify the files again.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>'sql01', 'sql02' | Backup-DbaXDatabase -Database AppDb -Path 'D:\Backups' -CopyOnly | Test-DbaXBackup</code>
/// <para>Each result carries SqlInstance, ServerBackupPath and BackupIdentity, so it can be piped to Test-DbaXBackup, and a Full result to Restore-DbaXDatabase, which then restores only that backup set.</para>
/// </example>
[Cmdlet(VerbsData.Backup, "DbaXDatabase", SupportsShouldProcess = true, ConfirmImpact = ConfirmImpact.Medium)]
[OutputType(typeof(SqlServerDiskBackupResult))]
public sealed class CmdletBackupDbaXDatabase : DbaXSqlServerOperationCmdlet
{
    /// <summary>Databases to back up.</summary>
    [Parameter(Mandatory = true, Position = 1)]
    [ValidateNotNullOrEmpty]
    public string[] Database { get; set; } = Array.Empty<string>();

    /// <summary>Existing directory, as seen by the SQL Server service account, that receives the backup files.</summary>
    [Parameter(Mandatory = true, Position = 2)]
    [Alias("BackupDirectory")]
    [ValidateNotNullOrEmpty]
    public string Path { get; set; } = string.Empty;

    /// <summary>Full, Differential or Log. Defaults to Full.</summary>
    [Parameter]
    public SqlServerDiskBackupKind Type { get; set; } = SqlServerDiskBackupKind.Full;

    /// <summary>
    /// Takes a copy-only backup, which leaves the differential base and log chain used by scheduled backups unchanged.
    /// Not valid with differential backups.
    /// </summary>
    [Parameter]
    public SwitchParameter CopyOnly { get; set; }

    private protected override string ErrorIdPrefix => "BackupDbaXDatabase";

    /// <summary>Backs up each database on each server.</summary>
    protected override async Task ProcessRecordAsync()
    {
        if (Type == SqlServerDiskBackupKind.Differential && CopyOnly.IsPresent)
        {
            ThrowTerminatingError(new ErrorRecord(
                new PSArgumentException("Differential backups cannot be copy-only.", nameof(CopyOnly)),
                ErrorIdPrefix + ".CopyOnlyDifferential", ErrorCategory.InvalidArgument, null));
        }

        foreach (var server in Server)
        {
            if (!TryBuildConnectionString(server, out var connectionString))
            {
                continue;
            }

            using var client = CreateClient(server);
            foreach (var database in Database)
            {
                string action = $"{(CopyOnly.IsPresent ? "Copy-only " : string.Empty)}{Type} backup to {Path}";
                if (!ShouldProcess($"{server}: {database}", action))
                {
                    continue;
                }

                await RunAsync($"{server}: {database}", async () =>
                {
                    var result = await client.BackupToDedicatedDiskAsync(connectionString, database, Path, Type,
                        CopyOnly.IsPresent, CommandTimeout, CancelToken).ConfigureAwait(false);
                    // Restore-DbaXDatabase binds BackupIdentity, so a piped result restores this backup set and no other.
                    var output = PSObject.AsPSObject(result);
                    output.Properties.Add(new PSNoteProperty("BackupIdentity", result.Header.Identity));
                    WriteResult(server, output);
                }).ConfigureAwait(false);
            }
        }
    }
}
