using System.Diagnostics;
using Microsoft.Data.Sqlite;
using SQLitePCL;

namespace DBAClientX;

public partial class SQLite
{
    /// <summary>Attempts planner optimization within a cooperative time budget.</summary>
    /// <param name="database">Path of an existing SQLite database.</param>
    /// <param name="timeBudget">Positive duration from one millisecond through <see cref="int.MaxValue"/> milliseconds.</param>
    /// <param name="cancellationToken">Caller cancellation, which always takes precedence over budget expiry.</param>
    /// <param name="busyTimeoutMs">Optional lock wait in milliseconds. Cancellable waits use short slices.</param>
    /// <returns>Elapsed time and whether the budget expired. Provider failures still throw.</returns>
    /// <remarks>
    /// Includes connection setup and waits for SQLite to unwind. File I/O, connection configuration and native
    /// rollback can outlast the deadline. An expired budget does not imply that no statistics were updated.
    /// </remarks>
    public async Task<SqliteOptimizationResult> OptimizeWithBudgetAsync(
        string database,
        TimeSpan timeBudget,
        CancellationToken cancellationToken = default,
        int? busyTimeoutMs = null)
    {
        if (timeBudget.TotalMilliseconds < 1 || timeBudget.TotalMilliseconds > int.MaxValue)
        {
            throw new ArgumentOutOfRangeException(nameof(timeBudget));
        }

        cancellationToken.ThrowIfCancellationRequested();
        var clock = Stopwatch.StartNew();
        using var deadline = new CancellationTokenSource(timeBudget);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, deadline.Token);
        try
        {
            await StartOptimization(database, linked.Token, busyTimeoutMs, freshConnection: true).ConfigureAwait(false);
        }
        catch (OperationCanceledException ex) when (ex.CancellationToken == linked.Token && linked.IsCancellationRequested)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return new SqliteOptimizationResult(true, clock.Elapsed);
        }

        cancellationToken.ThrowIfCancellationRequested();
        return new SqliteOptimizationResult(deadline.IsCancellationRequested, clock.Elapsed);
    }

    private Task StartOptimization(string database, CancellationToken token, int? busyTimeoutMs, bool freshConnection)
    {
        // Fresh connections have no query history. Check all main tables for growth (0x10000),
        // keeping ANALYZE (2) and the temporary analysis limit (0x10).
        string pragma = freshConnection ? "PRAGMA main.optimize(0x10012);" : "PRAGMA optimize;";
        return ExecuteMaintenancePragmaAsync(database, pragma, token, busyTimeoutMs,
            (command, cancellation) =>
            {
                if (!cancellation.CanBeCanceled) return command.ExecuteNonQuery();
                RunWithShortLockWaits(command.Connection!, ResolveBusyTimeoutMs(busyTimeoutMs),
                    () => ExecuteInterruptiblePragmas(command, cancellation));
                return 0;
            }, optimize: true, unpooled: freshConnection);
    }

    private const int SliceMs = 25;

    private static void RunWithShortLockWaits(SqliteConnection connection, int busy, Action action)
    {
        var handle = connection.Handle!;
        SqliteException.ThrowExceptionForRC(raw.sqlite3_busy_timeout(handle, Math.Min(SliceMs, busy)), handle);
        try
        {
            action();
        }
        finally
        {
            SqliteException.ThrowExceptionForRC(raw.sqlite3_busy_timeout(handle, busy), handle);
        }
    }

    private void ConfigureInterruptibleOptimization(SqliteConnection connection, SQLiteConnectionOptions? options,
        int busy, CancellationToken token)
    {
        // Even PRAGMA busy_timeout can hit SQLITE_LOCKED when another connection changes the schema.
        RunWithShortLockWaits(connection, busy, () =>
        {
            if (options != null)
            {
                using var setupInterrupt = RegisterStatementInterrupt(connection, token);
                ApplyManagedConnectionOptions(connection, options, applyBusyTimeout: false, maintenanceToken: token);
            }
        });
        token.ThrowIfCancellationRequested();
        ApplyConnectionConfiguration(connection, applyProfile: false);
    }

    private static void ExecuteInterruptiblePragmas(SqliteCommand command, CancellationToken token)
    {
        // Microsoft.Data.Sqlite retries BUSY inside ExecuteNonQuery, even after sqlite3_interrupt.
        // Retry only our fixed optimization and connection settings, never arbitrary user commands.
        var handle = command.Connection!.Handle!;
        var clock = Stopwatch.StartNew();
        var timeout = TimeSpan.FromSeconds(command.CommandTimeout);
        while (true)
        {
            token.ThrowIfCancellationRequested();
            int rc = raw.sqlite3_exec(handle, command.CommandText);
            if (rc == raw.SQLITE_OK) return;
            if ((rc & 0xff) is not (raw.SQLITE_BUSY or raw.SQLITE_LOCKED))
            {
                SqliteException.ThrowExceptionForRC(rc, handle);
            }
            token.ThrowIfCancellationRequested();
            if (timeout != TimeSpan.Zero && clock.Elapsed >= timeout)
            {
                SqliteException.ThrowExceptionForRC(rc, handle);
            }
            WaitWithCancellation(TimeSpan.FromMilliseconds(SliceMs), token);
        }
    }
}
