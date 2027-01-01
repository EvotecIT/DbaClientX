using System.Data;
using System.Management.Automation;
using System.Management.Automation.Runspaces;
using DBAClientX.PowerShell;

namespace DbaClientX.Tests;

[Collection(SqlitePoolCleanupCollection.Name)]
public sealed class BoundedTableWriteCmdletTests : IDisposable
{
    private readonly string _path = Path.Combine(Path.GetTempPath(), "dbaclientx-batches-" + Guid.NewGuid().ToString("N") + ".db");

    public BoundedTableWriteCmdletTests()
    {
        using var sqlite = new DBAClientX.SQLite();
        sqlite.ExecuteNonQuery(_path, "CREATE TABLE Records (Id INTEGER PRIMARY KEY, Name TEXT)");
    }

    [Fact]
    public void InputBatches_WriteBeforeUpstreamCompletes_AndFlushFinalRows()
    {
        using var ps = CreateShell();
        ps.AddScript("""
            1..5 | ForEach-Object {
                if ($_ -eq 3) {
                    $count = Invoke-DbaXSQLite -Database $db -Query 'SELECT COUNT(*) AS Rows FROM Records'
                    if ($count.Rows -ne 2) { throw 'The completed input batch was buffered.' }
                }
                if ($_ % 2) { [pscustomobject]@{ Id = $_; Name = "row$_" } }
                else { [pscustomobject]@{ Name = "row$_"; Id = $_ } }
            } | Write-DbaXTableData -Provider SQLite -ConnectionString $connection -DestinationTable Records -InputBatchSize 2 -BatchSize 1 -PassThru -ErrorAction Stop
            """);

        var result = Assert.Single(ps.Invoke());
        Assert.False(ps.HadErrors, string.Join("; ", ps.Streams.Error));
        Assert.Equal(5L, result.Properties["Rows"].Value);
        Assert.Equal(new[] { "row1", "row2", "row3", "row4", "row5" }, ReadNames());
    }

    [Theory]
    [InlineData("[pscustomobject]@{ Id = 3; Name = 'third'; Extra = 'must not disappear' }")]
    [InlineData("[pscustomobject]@{ Id = 'third'; Name = 'third' }")]
    public void InputBatches_RejectSchemaDrift_AndStopAfterError(string changedRow)
    {
        using var ps = CreateShell();
        ps.AddScript("""
            & {
                [pscustomobject]@{ Id = 1; Name = 'first' }
                [pscustomobject]@{ Id = 2; Name = 'second' }
            """ + "\n" + changedRow + "\n" + """

                [pscustomobject]@{ Id = 4; Name = 'must not be written' }
            } | Write-DbaXTableData -Provider SQLite -ConnectionString $connection -DestinationTable Records -InputBatchSize 1 -PassThru -ErrorAction Continue
            """);

        Assert.Empty(ps.Invoke());
        Assert.Contains("first batch", Assert.Single(ps.Streams.Error).Exception.Message, StringComparison.Ordinal);
        Assert.Equal(new[] { "first", "second" }, ReadNames());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void InputBatches_ProviderFailure_DoesNotWriteLaterBatches(bool stop)
    {
        using var ps = CreateShell();
        var script = """
            @(1, 2, 3, 1, 5, 6) | ForEach-Object {
                [pscustomobject]@{ Id = $_; Name = "row$_" }
            } | Write-DbaXTableData -Provider SQLite -ConnectionString $connection -DestinationTable Records -InputBatchSize 2 -PassThru -ErrorAction
            """ + (stop ? " Stop" : " Continue");
        ps.AddScript(stop ? "try {\n" + script + "\n} catch { 'caught' }" : script);

        var result = ps.Invoke();
        if (stop) Assert.Equal("caught", Assert.Single(result).BaseObject);
        else
        {
            Assert.Empty(result);
            Assert.Single(ps.Streams.Error);
        }
        Assert.Equal(new[] { "row1", "row2" }, ReadNames());
    }

    [Fact]
    public void InputBatches_NullBatch_PreservesFirstBatchTypes()
    {
        using var ps = CreateShell();
        ps.AddScript("""
            @(
                [pscustomobject]@{ Id = 1; Name = 'first' }
                [pscustomobject]@{ Name = $null; Id = 2 }
            ) | Write-DbaXTableData -Provider SQLite -ConnectionString $connection -DestinationTable Records -InputBatchSize 1 -ErrorAction Stop
            """);

        Assert.Empty(ps.Invoke());
        Assert.False(ps.HadErrors, string.Join("; ", ps.Streams.Error));
        Assert.Equal(new string?[] { "first", null }, ReadNames());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void InputBatches_WhatIfAndEmptyInput_DoNotWrite(bool empty)
    {
        using var ps = CreateShell();
        ps.AddScript(empty
            ? "@() | Write-DbaXTableData -Provider SQLite -ConnectionString $connection -DestinationTable Records -InputBatchSize 2 -PassThru -ErrorAction Stop"
            : "[pscustomobject]@{ Id = 1; Name = 'first' } | Write-DbaXTableData -Provider SQLite -ConnectionString $connection -DestinationTable Records -InputBatchSize 1 -WhatIf -ErrorAction Stop");

        var result = ps.Invoke();
        Assert.False(ps.HadErrors, string.Join("; ", ps.Streams.Error));
        if (empty) Assert.Equal(0L, Assert.Single(result).Properties["Rows"].Value);
        else Assert.Empty(result);
        Assert.Empty(ReadNames());
    }

    [Fact]
    public void InputBatches_RejectUnexpandedCollections_BeforeWriting()
    {
        using var ps = CreateShell();
        ps.AddScript("try { Write-DbaXTableData -Provider SQLite -ConnectionString $connection -DestinationTable Records -InputBatchSize 1 -InputObject @(1, 2) -ErrorAction Stop } catch { $_.Exception.Message }");

        Assert.Contains("individual rows", (string)Assert.Single(ps.Invoke()).BaseObject, StringComparison.Ordinal);
        Assert.Empty(ReadNames());
    }

    [Theory]
    [InlineData("")]
    [InlineData("-InputBatchSize 2")]
    public void ClearDestination_FailedWrite_KeepsThePreviousRows(string mode)
    {
        using var ps = CreateShell();
        ps.AddScript("""
            Invoke-DbaXSQLite -Database $db -Query "INSERT INTO Records VALUES (1, 'kept'), (2, 'kept too')"
            1, 1 | ForEach-Object { [pscustomobject]@{ Id = $_; Name = 'new' } } |
                Write-DbaXTableData -Provider SQLite -ConnectionString $connection -DestinationTable Records -ClearDestination -BatchSize 1 -ErrorAction Continue
            """ + " " + mode);

        ps.Invoke();

        Assert.Single(ps.Streams.Error);
        Assert.Equal(new[] { "kept", "kept too" }, ReadNames());
    }

    [Theory]
    [InlineData("Write-DbaXTableData", "$row = [pscustomobject]@{ Id = 0; Name = '' }")]
    [InlineData("Write-DbaXTableData", "$row = [ordered]@{ Id = 0; Name = '' }")]
    [InlineData("Write-DbaXTableData", "$row = [System.Collections.Generic.Dictionary[string, object]]::new()")]
    [InlineData("Write-DbaXTableData", "$table = [System.Data.DataTable]::new(); [void]$table.Columns.Add('Id', [int]); [void]$table.Columns.Add('Name'); $row = $table.NewRow()")]
    [InlineData("Invoke-DbaXBulkInsert", "$row = @{ Id = 0; Name = '' }")]
    public void ReusedInputObject_WritesTheValuesOfEveryRow(string command, string createRow)
    {
        using var ps = CreateShell();
        ps.AddScript(createRow + "\n& { foreach ($id in 1..3) { $row.Id = $id; $row.Name = \"row$id\"; , $row } } | " + command +
            " -Provider SQLite -ConnectionString $connection -DestinationTable Records -ErrorAction Stop");

        ps.Invoke();

        Assert.False(ps.HadErrors, string.Join("; ", ps.Streams.Error));
        Assert.Equal(new[] { "row1", "row2", "row3" }, ReadNames());
    }

    [Theory]
    [InlineData("Write-DbaXTableData")]
    [InlineData("Write-DbaXTableData -InputBatchSize 2")]
    [InlineData("Invoke-DbaXBulkInsert")]
    public void PassThru_LeavesOutRowsSkippedByAConflictRule(string command)
    {
        using var ps = CreateShell();
        ps.AddScript("""
            Invoke-DbaXSQLite -Database $db -Query 'CREATE TABLE Tags (Name TEXT UNIQUE ON CONFLICT IGNORE)'
            'a', 'b', 'a', 'c' | ForEach-Object { [pscustomobject]@{ Name = $_ } } |
            """ + command + " -Provider SQLite -ConnectionString $connection -DestinationTable Tags -PassThru -ErrorAction Stop");

        var result = Assert.Single(ps.Invoke());

        Assert.Equal(3L, Convert.ToInt64(result.Properties["Rows"].Value));
    }

    [Fact]
    public async Task InvokeDbaXSQLite_Stop_EndsTheRunningQueryBeforeItsLaterStatements()
    {
        using var ps = CreateShell();
        ps.AddScript("""
            Invoke-DbaXSQLite -Database $db -ErrorAction Stop -Query "
                INSERT INTO Records VALUES (1, 'before');
                WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < 20000000) SELECT COUNT(*) FROM n;
                INSERT INTO Records VALUES (2, 'after');"
            """);
        IAsyncResult run = ps.BeginInvoke();
        for (int attempt = 0; ReadNames().Length == 0 && attempt < 500 && !run.IsCompleted; attempt++) await Task.Delay(20);

        ps.Stop();

        Assert.Equal(new[] { "before" }, ReadNames());
    }

    [Fact]
    public void ReusedDataRow_ColumnsMovedBetweenRows_KeepsTheValuesInTheirColumns()
    {
        using var ps = CreateShell();
        ps.AddScript("""
            $table = [System.Data.DataTable]::new()
            [void]$table.Columns.Add('Name'); [void]$table.Columns.Add('Id')
            & {
                $row = $table.NewRow()
                $row['Id'] = '1'; $row['Name'] = 'row1'; , $row
                $table.Columns['Id'].SetOrdinal(0)
                $row['Id'] = '2'; $row['Name'] = 'row2'; , $row
            } | Write-DbaXTableData -Provider SQLite -ConnectionString $connection -DestinationTable Records -ErrorAction Stop
            """);

        ps.Invoke();

        Assert.Equal(new[] { "row1", "row2" }, ReadNames());
    }

    [Fact]
    public void InputBatches_ReusedDataRow_ReleaseTheValuesOfWrittenBatches()
    {
        using var ps = CreateShell();
        ps.AddScript("""
            Invoke-DbaXSQLite -Database $db -Query 'CREATE TABLE Files (Data BLOB)'
            $table = [System.Data.DataTable]::new()
            [void]$table.Columns.Add('Data', [byte[]])
            $seen = [System.Collections.Generic.List[WeakReference]]::new()
            & {
                $row = $table.NewRow()
                foreach ($id in 1..40) {
                    $bytes = [byte[]]::new(100)
                    $seen.Add([WeakReference]::new($bytes))
                    $row['Data'] = $bytes
                    , $row
                }
                [GC]::Collect(); [GC]::WaitForPendingFinalizers(); [GC]::Collect()
                $global:alive = @($seen | Where-Object IsAlive).Count
            } | Write-DbaXTableData -Provider SQLite -ConnectionString $connection -DestinationTable Files -InputBatchSize 2 -ErrorAction Stop
            $alive
            """);

        var alive = (int)Assert.Single(ps.Invoke()).BaseObject;

        // The last batch may still be referenced.
        Assert.InRange(alive, 0, 10);
    }

    [Theory]
    [InlineData("$table", 0, false)]
    [InlineData("(, $table.CreateDataReader())", 0, false)]
    [InlineData("(, [DBAClientX.DbaDataReader]::new($plain))", 0, false)]
    [InlineData("$table", 2, true)]
    [InlineData("(, $table.CreateDataReader())", 2, true)]
    [InlineData("(, [DBAClientX.DbaDataReader]::new($plain))", 2, true)]
    public void ClearDestination_SqlServer_ClearsOnlyWhenThereAreRows(string input, int rows, bool clears)
    {
        using var table = new DataTable();
        table.Columns.Add("Id", typeof(int));
        for (var id = 1; id <= rows; id++) table.Rows.Add(id);
        var sqlServer = new RecordingSqlServer();
        CmdletWriteDbaXTableData.SqlServerFactory = () => sqlServer;
        try
        {
            using var ps = CreateShell();
            ps.Runspace.SessionStateProxy.SetVariable("table", table);
            ps.Runspace.SessionStateProxy.SetVariable("plain", new CountingDataReader(table.CreateDataReader()));
            ps.AddScript("Write-DbaXTableData -Provider SqlServer -ConnectionString 'Server=unreachable.invalid;Database=d;Encrypt=True' " +
                "-DestinationTable dbo.Records -AutoCreateTable -ClearDestination -ErrorAction Stop -InputObject " + input);

            ps.Invoke();
        }
        finally
        {
            CmdletWriteDbaXTableData.SqlServerFactory = () => new DBAClientX.SqlServer();
        }

        Assert.Equal(clears ? 1 : 0, sqlServer.Statements.Count);
        Assert.Equal(Enumerable.Range(1, rows), sqlServer.Written);
    }

    private sealed class RecordingSqlServer : DBAClientX.SqlServer
    {
        internal List<string> Statements { get; } = new();
        internal List<int> Written { get; } = new();

        public override void BeginTransaction(string connectionString, IsolationLevel isolationLevel) { }

        public override void Commit() { }

        public override int ExecuteNonQuery(string connectionString, string query, IDictionary<string, object?>? parameters = null, bool useTransaction = false, IDictionary<string, SqlDbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
        {
            Statements.Add(query);
            return 0;
        }

        public override void BulkInsert(string connectionString, DataTable table, string destinationTable, DBAClientX.SqlServerBulkInsertOptions? options, bool useTransaction = false, int? batchSize = null, int? bulkCopyTimeout = null)
            => BulkInsert(connectionString, table.CreateDataReader(), destinationTable, options, useTransaction, batchSize, bulkCopyTimeout);

        public override void BulkInsert(string connectionString, IDataReader reader, string destinationTable, DBAClientX.SqlServerBulkInsertOptions? options, bool useTransaction = false, int? batchSize = null, int? bulkCopyTimeout = null)
        {
            while (reader.Read()) Written.Add(reader.GetInt32(0));
        }
    }

    private PowerShell CreateShell()
    {
        var state = InitialSessionState.CreateDefault();
        state.Commands.Add(new SessionStateCmdletEntry("Write-DbaXTableData", typeof(CmdletWriteDbaXTableData), null));
        state.Commands.Add(new SessionStateCmdletEntry("Invoke-DbaXBulkInsert", typeof(CmdletInvokeDbaXBulkInsert), null));
        state.Commands.Add(new SessionStateCmdletEntry("Invoke-DbaXSQLite", typeof(CmdletInvokeDbaXSQLite), null));
        state.Variables.Add(new SessionStateVariableEntry("db", _path, null));
        state.Variables.Add(new SessionStateVariableEntry("connection", DBAClientX.SQLite.BuildConnectionString(_path), null));
        return PowerShell.Create(state);
    }

    private string?[] ReadNames()
    {
        using var sqlite = new DBAClientX.SQLite { ReturnType = DBAClientX.ReturnType.DataTable };
        var table = (DataTable)sqlite.Query(_path, "SELECT Name FROM Records ORDER BY Id")!;
        return table.Rows.Cast<DataRow>().Select(row => row.IsNull(0) ? null : (string)row[0]).ToArray();
    }

    public void Dispose()
    {
        Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
        File.Delete(_path);
        File.Delete(_path + "-wal");
        File.Delete(_path + "-shm");
    }
}
