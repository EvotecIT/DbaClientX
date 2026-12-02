using System.Collections;
using System.Collections.ObjectModel;
using System.Management.Automation;
using System.Management.Automation.Runspaces;
using DBAClientX;
using DBAClientX.PowerShell;

namespace DbaClientX.Tests;

[Collection(CmdletFactoryCollection.Name)]
public class SqlServerOperationCmdletTests
{
    [Fact]
    public void BackupRestoreAndIntegrityCheck_ChainThroughThePipeline()
    {
        var fake = new FakeRecoverySqlServer();
        var output = Run(fake, ps => ps
            .AddCommand("Backup-DbaXDatabase").AddParameter("SqlInstance", "sql01").AddParameter("Database", "AppDb")
                .AddParameter("Path", @"D:\Backups").AddParameter("CopyOnly")
            .AddCommand("Restore-DbaXDatabase").AddParameter("DatabaseName", "AppDb Copy")
                .AddParameter("DestinationDirectory", @"E:\Data\")
            .AddCommand("Test-DbaXDatabaseIntegrity").AddParameter("PhysicalOnly"));

        var result = Assert.Single(output);
        Assert.Equal("sql01", result.Properties["SqlInstance"].Value);
        Assert.IsType<SqlServerIntegrityCheckResult>(result.BaseObject);

        Assert.Equal(("AppDb", @"D:\Backups", SqlServerDiskBackupKind.Full, true), fake.Backup);
        Assert.Equal(FakeRecoverySqlServer.BackupPath, fake.Restored!.ServerBackupPath);
        Assert.Equal("AppDb Copy", fake.Restored.TargetDatabaseName);
        Assert.Equal(@"E:\Data\AppDb_Copy_AppDb.mdf", fake.Restored.FileDestinations["AppDb"]);
        Assert.Equal(@"E:\Data\AppDb_Copy_AppDb_log.ldf", fake.Restored.FileDestinations["AppDb_log"]);
        Assert.Equal(("AppDb Copy", true), fake.Checked);
        Assert.Equal(0, fake.HeaderReads);
        Assert.Same(fake.LastBackupHeader!.Identity, fake.PreparedIdentity);
        Assert.All(fake.ConnectionStrings, c => Assert.Contains("sql01", c, StringComparison.Ordinal));
    }

    [Fact]
    public void TestBackup_VerifiesEachPipedBackupAndReturnsItsHeader()
    {
        var fake = new FakeRecoverySqlServer();
        var output = Run(fake, ps => ps
            .AddCommand("Backup-DbaXDatabase").AddParameter("SqlInstance", "sql01").AddParameter("Database", new[] { "AppDb", "Sales" })
                .AddParameter("Path", @"D:\Backups").AddParameter("Type", SqlServerDiskBackupKind.Log)
            .AddCommand("Test-DbaXBackup"));

        Assert.Equal(2, output.Count);
        Assert.Equal(new[] { FakeRecoverySqlServer.BackupPath, FakeRecoverySqlServer.BackupPath }, fake.Verified);
        Assert.All(output, o => Assert.Equal(true, o.Properties["Verified"].Value));
        Assert.All(output, o => Assert.Equal("sql01", o.Properties["SqlInstance"].Value));
    }

    [Fact]
    public void TestBackup_FailsWhenTheFileChangesDuringVerification()
    {
        var fake = new FakeRecoverySqlServer { ReplaceFileDuringVerify = true };
        using var ps = CreatePowerShell(fake);
        ps.AddCommand("Test-DbaXBackup").AddParameter("SqlInstance", "sql01").AddParameter("Path", FakeRecoverySqlServer.BackupPath);

        var output = ps.Invoke();

        Assert.Empty(output);
        var error = Assert.Single(ps.Streams.Error);
        // Error records name the provider exception type without its message.
        Assert.Contains("InvalidDataException", error.Exception.Message, StringComparison.Ordinal);
        Assert.Equal(new[] { FakeRecoverySqlServer.BackupPath }, fake.Verified);
    }

    [Fact]
    public void TestBackup_ReturnsTheSetThatWasVerified()
    {
        var fake = new FakeRecoverySqlServer();
        var output = Run(fake, ps => ps.AddCommand("Test-DbaXBackup").AddParameter("SqlInstance", "sql01")
            .AddParameter("Path", FakeRecoverySqlServer.BackupPath));

        var result = Assert.Single(output);
        Assert.Equal(2, fake.HeaderReads);
        Assert.Equal("AppDb", ((SqlServerDiskBackupHeader)result.BaseObject).DatabaseName);
        Assert.Equal(true, result.Properties["Verified"].Value);
    }

    [Fact]
    public void Restore_WhatIfPlansWithoutRestoring()
    {
        var fake = new FakeRecoverySqlServer();
        var output = Run(fake, ps => ps.AddCommand("Restore-DbaXDatabase").AddParameter("SqlInstance", "sql01")
            .AddParameter("Path", FakeRecoverySqlServer.BackupPath).AddParameter("DatabaseName", "AppDb_Test")
            .AddParameter("DestinationDirectory", "/var/opt/mssql/data").AddParameter("WhatIf"));

        Assert.Empty(output);
        Assert.NotNull(fake.Prepared);
        Assert.Equal("/var/opt/mssql/data/AppDb_Test_AppDb_log.ldf", fake.Prepared!["AppDb_log"]);
        Assert.Null(fake.Restored);
    }

    [Fact]
    public void Restore_FileMappingMustCoverEveryLogicalFile()
    {
        var fake = new FakeRecoverySqlServer();
        var map = new Hashtable { ["AppDb"] = @"E:\Data\a.mdf" };
        using var ps = CreatePowerShell(fake);
        ps.AddCommand("Restore-DbaXDatabase").AddParameter("SqlInstance", "sql01")
            .AddParameter("Path", FakeRecoverySqlServer.BackupPath).AddParameter("DatabaseName", "AppDb_Test")
            .AddParameter("FileMapping", map);

        var output = ps.Invoke();

        Assert.Empty(output);
        var error = Assert.Single(ps.Streams.Error);
        Assert.Contains("AppDb_log", error.ToString(), StringComparison.Ordinal);
        Assert.Null(fake.Prepared);
        Assert.Null(fake.Restored);
    }

    [Fact]
    public void Restore_GivesLogicalFilesThatShareASafeNameTheirOwnFile()
    {
        var fake = new FakeRecoverySqlServer
        {
            BackupFiles = new SqlServerBackupFileInfo[]
            {
                new("App Data", @"C:\SQL\a.ndf", "D", 1),
                new("App@Data", @"C:\SQL\b.ndf", "D", 1)
            }
        };
        Run(fake, ps => ps.AddCommand("Restore-DbaXDatabase").AddParameter("SqlInstance", "sql01")
            .AddParameter("Path", FakeRecoverySqlServer.BackupPath).AddParameter("DatabaseName", "Copy")
            .AddParameter("DestinationDirectory", @"E:\Data"));

        Assert.Equal(@"E:\Data\Copy_App_Data.ndf", fake.Restored!.FileDestinations["App Data"]);
        Assert.Equal(@"E:\Data\Copy_App_Data_2.ndf", fake.Restored.FileDestinations["App@Data"]);
    }

    [Fact]
    public void Restore_ByPathReadsTheIdentityFromTheFile()
    {
        var fake = new FakeRecoverySqlServer();
        Run(fake, ps => ps.AddCommand("Restore-DbaXDatabase").AddParameter("SqlInstance", "sql01")
            .AddParameter("Path", FakeRecoverySqlServer.BackupPath).AddParameter("DatabaseName", "Copy")
            .AddParameter("DestinationDirectory", @"E:\Data"));

        Assert.Equal(1, fake.HeaderReads);
        Assert.NotNull(fake.PreparedIdentity);
    }

    [Theory]
    [InlineData("Backup-DbaXDatabase")]
    [InlineData("Restore-DbaXDatabase")]
    [InlineData("Test-DbaXDatabaseIntegrity")]
    public void BlankServerEntry_FailsAloneAndTheNextServerRuns(string command)
    {
        var fake = new FakeRecoverySqlServer();
        using var ps = CreatePowerShell(fake);
        ps.AddCommand(command).AddParameter("SqlInstance", new[] { " ", "good" });
        if (command == "Restore-DbaXDatabase")
        {
            ps.AddParameter("Path", FakeRecoverySqlServer.BackupPath).AddParameter("DatabaseName", "Copy")
                .AddParameter("DestinationDirectory", @"E:\Data");
        }
        else
        {
            ps.AddParameter("Database", "AppDb");
            if (command == "Backup-DbaXDatabase") ps.AddParameter("Path", @"D:\Backups");
        }

        var output = ps.Invoke();

        var result = Assert.Single(output);
        Assert.Equal("good", result.Properties["SqlInstance"].Value);
        Assert.Single(ps.Streams.Error);
    }

    [Fact]
    public void BlankServerEntry_StopsUnderErrorActionStop()
    {
        var fake = new FakeRecoverySqlServer();
        using var ps = CreatePowerShell(fake);
        ps.AddCommand("Test-DbaXDatabaseIntegrity").AddParameter("SqlInstance", new[] { " ", "good" })
            .AddParameter("Database", "AppDb").AddParameter("ErrorAction", ActionPreference.Stop);

        Assert.ThrowsAny<RuntimeException>(() => ps.Invoke());
        Assert.Null(fake.Checked);
    }

    [Fact]
    public void Backup_DifferentialCannotBeCopyOnly()
    {
        var fake = new FakeRecoverySqlServer();
        using var ps = CreatePowerShell(fake);
        ps.AddCommand("Backup-DbaXDatabase").AddParameter("SqlInstance", "sql01").AddParameter("Database", "AppDb")
            .AddParameter("Path", @"D:\Backups").AddParameter("Type", SqlServerDiskBackupKind.Differential).AddParameter("CopyOnly");

        Assert.ThrowsAny<RuntimeException>(() => ps.Invoke());
        Assert.Null(fake.Backup);
    }

    [Fact]
    public void IntegrityCheck_FailureOnOneServerDoesNotStopTheNext()
    {
        var fake = new FakeRecoverySqlServer { FailingServer = "bad" };
        using var ps = CreatePowerShell(fake);
        ps.AddCommand("Test-DbaXDatabaseIntegrity").AddParameter("SqlInstance", new[] { "bad", "good" })
            .AddParameter("Database", "AppDb");

        var output = ps.Invoke();

        var result = Assert.Single(output);
        Assert.Equal("good", result.Properties["SqlInstance"].Value);
        var error = Assert.Single(ps.Streams.Error);
        Assert.Equal("bad: AppDb", error.TargetObject);
    }

    private static Collection<PSObject> Run(FakeRecoverySqlServer fake, Action<PowerShell> build)
    {
        using var ps = CreatePowerShell(fake);
        build(ps);
        var output = ps.Invoke();
        Assert.Empty(ps.Streams.Error);
        return output;
    }

    private static PowerShell CreatePowerShell(FakeRecoverySqlServer fake)
    {
        DbaXSqlServerOperationCmdlet.SqlServerFactory = () => fake;
        var state = InitialSessionState.CreateDefault();
        state.Commands.Add(new SessionStateCmdletEntry("Backup-DbaXDatabase", typeof(CmdletBackupDbaXDatabase), null));
        state.Commands.Add(new SessionStateCmdletEntry("Test-DbaXBackup", typeof(CmdletTestDbaXBackup), null));
        state.Commands.Add(new SessionStateCmdletEntry("Restore-DbaXDatabase", typeof(CmdletRestoreDbaXDatabase), null));
        state.Commands.Add(new SessionStateCmdletEntry("Test-DbaXDatabaseIntegrity", typeof(CmdletTestDbaXDatabaseIntegrity), null));
        return PowerShell.Create(state);
    }

    /// <summary>Records recovery calls instead of contacting SQL Server. One instance serves every cmdlet in a test.</summary>
    private sealed class FakeRecoverySqlServer : SqlServer
    {
        internal const string BackupPath = @"D:\Backups\DbaClientX-1.bak";

        internal string? FailingServer { get; init; }
        internal SqlServerBackupFileInfo[] BackupFiles { get; init; } = Files;
        internal bool ReplaceFileDuringVerify { get; init; }
        private SqlServerDiskBackupHeader _fileHeader = Header("AppDb", SqlServerDiskBackupKind.Full, true);
        internal List<string> ConnectionStrings { get; } = new();
        internal (string, string, SqlServerDiskBackupKind, bool)? Backup { get; private set; }
        internal List<string> Verified { get; } = new();
        internal IReadOnlyDictionary<string, string>? Prepared { get; private set; }
        internal SqlServerRestorePlan? Restored { get; private set; }
        internal (string, bool)? Checked { get; private set; }
        internal int HeaderReads { get; private set; }
        internal SqlServerDiskBackupHeader? LastBackupHeader { get; private set; }
        internal SqlServerBackupIdentity? PreparedIdentity { get; private set; }

        private static SqlServerDiskBackupHeader Header(string database, SqlServerDiskBackupKind kind, bool copyOnly)
            => new(database, Guid.NewGuid(), null, "media", Guid.NewGuid(), (int)kind, copyOnly, true, false);

        private static readonly SqlServerBackupFileInfo[] Files =
        {
            new("AppDb", @"C:\SQL\AppDb.mdf", "D", 1024),
            new("AppDb_log", @"C:\SQL\AppDb_log.ldf", "L", 512)
        };

        public override Task<SqlServerDiskBackupResult> BackupToDedicatedDiskAsync(string connectionString, string databaseName,
            string serverBackupDirectory, SqlServerDiskBackupKind kind, bool copyOnly, int commandTimeoutSeconds = 3600,
            CancellationToken cancellationToken = default)
        {
            ConnectionStrings.Add(connectionString);
            Backup = (databaseName, serverBackupDirectory, kind, copyOnly);
            LastBackupHeader = Header(databaseName, kind, copyOnly);
            return Task.FromResult(new SqlServerDiskBackupResult(BackupPath, LastBackupHeader));
        }

        public override Task VerifyDiskBackupAsync(string connectionString, string serverBackupPath,
            int commandTimeoutSeconds = 3600, CancellationToken cancellationToken = default)
        {
            Verified.Add(serverBackupPath);
            if (ReplaceFileDuringVerify)
            {
                _fileHeader = Header("Other", SqlServerDiskBackupKind.Full, true);
            }

            return Task.CompletedTask;
        }

        public override Task<SqlServerDiskBackupHeader> ReadDiskBackupHeaderAsync(string connectionString, string serverBackupPath,
            int commandTimeoutSeconds = 3600, CancellationToken cancellationToken = default)
        {
            HeaderReads++;
            return Task.FromResult(_fileHeader);
        }

        public override Task<IReadOnlyList<SqlServerBackupFileInfo>> ReadDiskBackupFileListAsync(string connectionString,
            string serverBackupPath, int commandTimeoutSeconds = 3600, CancellationToken cancellationToken = default)
            => Task.FromResult<IReadOnlyList<SqlServerBackupFileInfo>>(BackupFiles);

        public override Task<SqlServerRestorePlan> PrepareRestoreAsNewAsync(string connectionString, string serverBackupPath,
            string targetDatabaseName, SqlServerBackupIdentity expectedBackup, IReadOnlyDictionary<string, string> fileDestinations,
            int commandTimeoutSeconds = 3600, CancellationToken cancellationToken = default)
        {
            ConnectionStrings.Add(connectionString);
            Prepared = fileDestinations;
            PreparedIdentity = expectedBackup;
            return Task.FromResult(new SqlServerRestorePlan(serverBackupPath, targetDatabaseName,
                Header(expectedBackup.SourceDatabaseName, SqlServerDiskBackupKind.Full, true), BackupFiles, fileDestinations));
        }

        public override Task RestoreDatabaseAsNewAsync(string connectionString, SqlServerRestorePlan plan,
            int commandTimeoutSeconds = 3600, CancellationToken cancellationToken = default)
        {
            Restored = plan;
            return Task.CompletedTask;
        }

        public override Task<SqlServerIntegrityCheckResult> CheckDatabaseIntegrityAsync(string connectionString, string databaseName,
            SqlServerIntegrityCheckOptions? options = null, int commandTimeoutSeconds = 3600, CancellationToken cancellationToken = default)
        {
            if (FailingServer is not null && connectionString.Contains("Data Source=" + FailingServer + ";", StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException("CHECKDB could not start.");
            }

            ConnectionStrings.Add(connectionString);
            Checked = (databaseName, options!.PhysicalOnly);
            return Task.FromResult(new SqlServerIntegrityCheckResult(databaseName, options.PhysicalOnly, TimeSpan.FromSeconds(1), 0,
                Array.Empty<SqlServerIntegrityIssue>()));
        }

        protected override void Dispose(bool disposing)
        {
            // Shared across cmdlets in one pipeline; nothing to release.
        }
    }
}
