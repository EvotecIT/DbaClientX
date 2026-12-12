using DBAClientX;

namespace DbaClientX.Tests;

public sealed class SqliteMaintenanceProgressTests : IDisposable
{
    private readonly string _file = Path.GetTempFileName();
    private readonly SQLite _db = new() { CommandTimeout = 3 };

    public SqliteMaintenanceProgressTests()
    {
        _db.ExecuteNonQuery(_file, """
            PRAGMA journal_mode=WAL;
            CREATE TABLE samples(id INTEGER PRIMARY KEY, target INTEGER NOT NULL);
            WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM seq WHERE i<5000)
            INSERT INTO samples SELECT i,i%50 FROM seq;
            CREATE INDEX target_idx ON samples(target);
            """);
    }

    [Fact]
    public async Task OptimizeWithBudgetAsync_BusyWriter_ReportsExpiryThenAllowsStatisticsAndWrites()
    {
        using var writer = _db.OpenDbConnection(_file);
        using var transaction = writer.BeginTransaction();
        SqliteOptimizationResult expired = await _db.OptimizeWithBudgetAsync(_file, TimeSpan.FromMilliseconds(100), busyTimeoutMs: 10);
        Assert.True(expired.BudgetExpired);
        Assert.True(expired.Elapsed > TimeSpan.Zero);
        transaction.Rollback();

        SqliteOptimizationResult completed = await _db.OptimizeWithBudgetAsync(_file, TimeSpan.FromSeconds(30));
        Assert.False(completed.BudgetExpired);
        Assert.Equal(1L, await _db.ExecuteScalarAsync(_file, "SELECT count(*) FROM sqlite_stat1 WHERE idx='target_idx';"));
        Assert.Equal(1, await _db.ExecuteNonQueryAsync(_file, "INSERT INTO samples VALUES(5001, 1);"));
        Assert.Equal(5001L, await _db.ExecuteScalarAsync(_file, "SELECT count(*) FROM samples;"));
    }

    [Fact]
    public async Task OptimizeAsync_CanceledWhileWaitingForWriter_PreservesCallerTokenAndDoesNotRunLater()
    {
        using var writer = _db.OpenDbConnection(_file);
        using var transaction = writer.BeginTransaction();
        using var caller = new CancellationTokenSource();
        _db.ConfigureConnection = _ => caller.CancelAfter(100);
        OperationCanceledException canceled = await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => _db.OptimizeAsync(_file, caller.Token, busyTimeoutMs: 10));
        Assert.Equal(caller.Token, canceled.CancellationToken);
        _db.ConfigureConnection = null;
        transaction.Rollback();

        Assert.Equal(0L, await _db.ExecuteScalarAsync(_file, "SELECT count(*) FROM sqlite_master WHERE name='sqlite_stat1';"));
        Assert.Equal("ok", await _db.ExecuteScalarAsync(_file, "PRAGMA quick_check;"));
    }

    [Fact]
    public async Task OptimizeWithBudgetAsync_CallerCancelsDuringConfiguration_DoesNotStartOptimization()
    {
        using var caller = new CancellationTokenSource();
        _db.ConfigureConnection = _ => caller.Cancel();
        OperationCanceledException canceled = await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => _db.OptimizeWithBudgetAsync(_file, TimeSpan.FromSeconds(10), caller.Token));
        Assert.Equal(caller.Token, canceled.CancellationToken);
        _db.ConfigureConnection = null;
        Assert.Equal(0L, await _db.ExecuteScalarAsync(_file, "SELECT count(*) FROM sqlite_master WHERE name='sqlite_stat1';"));
    }

    [Fact]
    public async Task CheckpointWithResultAsync_ActiveWriter_ReportsBusyThenReturnsFrameCountsAfterCommit()
    {
        using var writer = _db.OpenDbConnection(_file);
        using var transaction = writer.BeginTransaction();
        using var command = writer.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = "INSERT INTO samples VALUES(5001, 1);";
        command.ExecuteNonQuery();

        var busy = await _db.CheckpointWithResultAsync(_file, SqliteCheckpointMode.Truncate, busyTimeoutMs: 10);
        Assert.True(busy.Busy);
        transaction.Commit();
        var result = await _db.CheckpointWithResultAsync(_file);
        Assert.False(result.Busy);
        Assert.True(result.LogFrames > 0);
        Assert.Equal(result.LogFrames, result.CheckpointedFrames);
        Assert.True(result.Elapsed > TimeSpan.Zero);
        Assert.Equal(5001L, await _db.ExecuteScalarAsync(_file, "SELECT count(*) FROM samples;"));
    }

    [Fact]
    public async Task OptimizeWithBudgetAsync_CommandTimeoutBeforeBudget_SurfacesProviderFailure()
    {
        using var writer = _db.OpenDbConnection(_file);
        using var transaction = writer.BeginTransaction();
        _db.CommandTimeout = 1;
        await Assert.ThrowsAsync<DbaQueryExecutionException>(
            () => _db.OptimizeWithBudgetAsync(_file, TimeSpan.FromSeconds(30)));
    }

    [Fact]
    public async Task CheckpointWithResultAsync_RollbackJournal_PreservesSqliteSentinels()
    {
        await _db.ExecuteNonQueryAsync(_file, "PRAGMA journal_mode=DELETE;");
        var result = await _db.CheckpointWithResultAsync(_file);
        Assert.False(result.Busy);
        Assert.Equal(-1, result.LogFrames);
        Assert.Equal(-1, result.CheckpointedFrames);
    }

    [Fact]
    public async Task OptimizeWithBudgetAsync_FreshConnectionAfterGrowth_RefreshesExistingStatistics()
    {
        await _db.ExecuteNonQueryAsync(_file, """
            DELETE FROM samples WHERE id > 50;
            ANALYZE samples;
            WITH RECURSIVE seq(i) AS (SELECT 51 UNION ALL SELECT i+1 FROM seq WHERE i<50000)
            INSERT INTO samples SELECT i,i%50 FROM seq;
            """);
        const string estimate = "SELECT CAST(stat AS INTEGER) FROM sqlite_stat1 WHERE idx='target_idx';";
        Assert.Equal(50L, await _db.ExecuteScalarAsync(_file, estimate));

        var result = await _db.OptimizeWithBudgetAsync(_file, TimeSpan.FromSeconds(30));
        Assert.False(result.BudgetExpired);
        Assert.True(Convert.ToInt64(await _db.ExecuteScalarAsync(_file, estimate)) > 5000);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task OptimizeWithBudgetAsync_SchemaLockedDuringSetup_ReturnsBeforeLockReleased(bool profile)
    {
        string uri = new Uri(_file).AbsoluteUri + "?cache=shared";
        using var writer = _db.OpenDbConnection(uri);
        using var transaction = writer.BeginTransaction();
        using var command = writer.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = "CREATE TABLE held(id INTEGER);";
        command.ExecuteNonQuery();

        _db.CommandTimeout = 0;
        if (profile) _db.ConnectionOptions = new SQLiteConnectionOptions { Pooling = true };
        var task = _db.OptimizeWithBudgetAsync(uri, TimeSpan.FromMilliseconds(100));
        try
        {
            var result = await task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(result.BudgetExpired);
        }
        finally
        {
            transaction.Rollback();
            await task.WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task MaintenanceAsync_CancellationInsideConnectionCallback_PreservesCallerSql(bool optimize)
    {
        using var caller = new CancellationTokenSource();
        _db.ConfigureConnection = connection =>
        {
            connection.CreateFunction<long, long>("cancel_once", id =>
            {
                if (id == 1) caller.Cancel();
                return id;
            });
            using var command = connection.CreateCommand();
            command.CommandText = "INSERT INTO samples SELECT cancel_once(id)+5000,target FROM samples WHERE id<=5000;";
            command.ExecuteNonQuery();
        };

        var canceled = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => optimize
            ? _db.OptimizeWithBudgetAsync(_file, TimeSpan.FromSeconds(30), caller.Token)
            : _db.CheckpointAsync(_file, cancellationToken: caller.Token));
        Assert.Equal(caller.Token, canceled.CancellationToken);
        _db.ConfigureConnection = null;
        Assert.Equal(10000L, await _db.ExecuteScalarAsync(_file, "SELECT count(*) FROM samples;"));
    }

    public void Dispose()
    {
        _db.Dispose();
        File.Delete(_file);
        File.Delete(_file + "-wal");
        File.Delete(_file + "-shm");
    }
}
