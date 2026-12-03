using System.Text;

namespace DBAClientX.PowerShell;

/// <summary>Restores a SQL Server backup file as a new database.</summary>
/// <para>Reads and verifies the backup, places each database file in the destination you choose, and restores it under a new name. It never uses REPLACE, so an existing database is never overwritten; the restore fails if the name or files are already in use.</para>
/// <para>Paths are resolved on the SQL Server host. The restored database is left in place for your checks; remove it yourself when you no longer need it.</para>
/// <example>
/// <summary>Restore last night's backup as a copy for testing.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Restore-DbaXDatabase -SqlInstance sql01 -Path 'D:\Backups\AppDb.bak' -DatabaseName AppDb_Test -DestinationDirectory 'D:\Data'</code>
/// <para>Creates AppDb_Test with its data and log files in D:\Data, named after the new database and each logical file.</para>
/// </example>
/// <example>
/// <summary>Back up, restore as new and check integrity in one pipeline.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Backup-DbaXDatabase -SqlInstance sql01 -Database AppDb -Path 'D:\Backups' -CopyOnly |
///     Restore-DbaXDatabase -DatabaseName AppDb_Verify -DestinationDirectory 'D:\Data' |
///     Test-DbaXDatabaseIntegrity</code>
/// <para>The restore result carries SqlInstance and the new database name, so it can be piped on.</para>
/// </example>
[Cmdlet(VerbsData.Restore, "DbaXDatabase", SupportsShouldProcess = true, ConfirmImpact = ConfirmImpact.Medium, DefaultParameterSetName = "Directory")]
[OutputType(typeof(SqlServerRestorePlan))]
public sealed class CmdletRestoreDbaXDatabase : DbaXSqlServerOperationCmdlet
{
    /// <summary>Backup file, as seen by the SQL Server service account.</summary>
    [Parameter(Mandatory = true, Position = 1, ValueFromPipelineByPropertyName = true)]
    [Alias("ServerBackupPath", "FullName")]
    [ValidateNotNullOrEmpty]
    public string Path { get; set; } = string.Empty;

    /// <summary>Name of the new database. It must not exist yet.</summary>
    [Parameter(Mandatory = true, Position = 2)]
    [Alias("RestoredDatabaseName", "AsNew")]
    [ValidateNotNullOrEmpty]
    public string DatabaseName { get; set; } = string.Empty;

    /// <summary>
    /// Existing directory, as seen by the SQL Server service account, for every restored file. Files are named
    /// after the new database and each logical file name.
    /// </summary>
    [Parameter(Mandatory = true, ParameterSetName = "Directory")]
    [ValidateNotNullOrEmpty]
    public string DestinationDirectory { get; set; } = string.Empty;

    /// <summary>Full destination path for each logical file in the backup, keyed by logical file name.</summary>
    [Parameter(Mandatory = true, ParameterSetName = "Map")]
    [ValidateNotNull]
    public Hashtable FileMapping { get; set; } = new();

    /// <summary>
    /// Backup set the file must still contain. Results piped from Backup-DbaXDatabase and Test-DbaXBackup carry it,
    /// so the restore fails if the file at Path now holds a different backup. Without it, the identity is read from
    /// the file.
    /// </summary>
    [Parameter(ValueFromPipelineByPropertyName = true)]
    [Alias("Identity")]
    public SqlServerBackupIdentity? BackupIdentity { get; set; }

    private protected override string ErrorIdPrefix => "RestoreDbaXDatabase";

    /// <summary>Plans and restores the backup on each server.</summary>
    protected override async Task ProcessRecordAsync()
    {
        foreach (var server in Server)
        {
            if (!TryBuildConnectionString(server, out var connectionString))
            {
                continue;
            }

            using var client = CreateClient(server);
            await RunAsync($"{server}: {DatabaseName}", async () =>
            {
                // The provider checks the file against this identity before and during the restore.
                var identity = BackupIdentity
                    ?? (await client.ReadDiskBackupHeaderAsync(connectionString, Path, CommandTimeout, CancelToken).ConfigureAwait(false)).Identity;
                var files = await client.ReadDiskBackupFileListAsync(connectionString, Path, CommandTimeout, CancelToken).ConfigureAwait(false);
                var destinations = ParameterSetName == "Map" ? MapFiles(files) : PlaceFiles(files);
                var plan = await client.PrepareRestoreAsNewAsync(connectionString, Path, DatabaseName, identity,
                    destinations, CommandTimeout, CancelToken).ConfigureAwait(false);
                if (!ShouldProcess($"{server}: {DatabaseName}", $"Restore {identity.SourceDatabaseName} from {Path} as a new database"))
                {
                    return;
                }

                await client.RestoreDatabaseAsNewAsync(connectionString, plan, CommandTimeout, CancelToken).ConfigureAwait(false);
                var output = PSObject.AsPSObject(plan);
                output.Properties.Add(new PSNoteProperty("Database", plan.TargetDatabaseName));
                WriteResult(server, output);
            }).ConfigureAwait(false);
        }
    }

    private Dictionary<string, string> MapFiles(IReadOnlyList<SqlServerBackupFileInfo> files)
    {
        var map = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (DictionaryEntry entry in FileMapping)
        {
            map[Convert.ToString(entry.Key, System.Globalization.CultureInfo.InvariantCulture) ?? string.Empty] =
                Convert.ToString(entry.Value, System.Globalization.CultureInfo.InvariantCulture) ?? string.Empty;
        }

        var missing = files.Where(f => !map.ContainsKey(f.LogicalName)).Select(f => f.LogicalName).ToArray();
        if (missing.Length > 0)
        {
            throw new PSArgumentException(
                "FileMapping has no destination for logical file(s): " + string.Join(", ", missing) + ".", nameof(FileMapping));
        }

        return files.ToDictionary(f => f.LogicalName, f => map[f.LogicalName], StringComparer.OrdinalIgnoreCase);
    }

    private Dictionary<string, string> PlaceFiles(IReadOnlyList<SqlServerBackupFileInfo> files)
    {
        string separator = DestinationDirectory.Contains('\\') ? "\\" : "/";
        string directory = DestinationDirectory.TrimEnd('\\', '/');
        var destinations = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        var used = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var file in files)
        {
            // Logical names that differ only in characters SafeName replaces would share a file; number the later ones.
            string stem = directory + separator + SafeName(DatabaseName) + "_" + SafeName(file.LogicalName);
            string extension = Extension(file);
            string path = stem + extension;
            for (int n = 2; !used.Add(path); n++)
            {
                path = stem + "_" + n.ToString(System.Globalization.CultureInfo.InvariantCulture) + extension;
            }

            destinations[file.LogicalName] = path;
        }

        return destinations;
    }

    internal static string Extension(SqlServerBackupFileInfo file)
    {
        string original = file.OriginalPhysicalName ?? string.Empty;
        int slash = Math.Max(original.LastIndexOf('\\'), original.LastIndexOf('/'));
        string name = original.Substring(slash + 1);
        int dot = name.LastIndexOf('.');
        if (dot > 0 && name.Length - dot <= 5)
        {
            return name.Substring(dot);
        }

        return string.Equals(file.FileType, "L", StringComparison.OrdinalIgnoreCase) ? ".ldf"
            : string.Equals(file.FileType, "D", StringComparison.OrdinalIgnoreCase) ? ".ndf"
            : string.Empty;
    }

    internal static string SafeName(string value)
    {
        var builder = new StringBuilder(value.Length);
        foreach (char c in value)
        {
            builder.Append(char.IsLetterOrDigit(c) || c == '_' || c == '-' || c == '.' ? c : '_');
        }

        return builder.ToString();
    }
}
