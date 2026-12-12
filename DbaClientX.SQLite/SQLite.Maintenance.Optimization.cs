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
            await OptimizeAsync(database, linked.Token, busyTimeoutMs).ConfigureAwait(false);
        }
        catch (OperationCanceledException ex) when (ex.CancellationToken == linked.Token && linked.IsCancellationRequested)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return new SqliteOptimizationResult(true, clock.Elapsed);
        }

        cancellationToken.ThrowIfCancellationRequested();
        return new SqliteOptimizationResult(deadline.IsCancellationRequested, clock.Elapsed);
    }

    private static int ExecuteOptimize(SqliteCommand command, CancellationToken token, int busyTimeoutMs)
    {
        if (!token.CanBeCanceled) return command.ExecuteNonQuery();

        // Microsoft.Data.Sqlite retries BUSY inside ExecuteNonQuery, even after sqlite3_interrupt.
        // Own the retry only for this fixed pragma on a dedicated, unpooled connection. Never replay
        // arbitrary SQL or a caller transaction. Keep the provider's overall command timeout.
        var handle = command.Connection!.Handle!;
        const int sliceMs = 25;
        SqliteException.ThrowExceptionForRC(raw.sqlite3_busy_timeout(handle, Math.Min(sliceMs, busyTimeoutMs)), handle);
        var clock = Stopwatch.StartNew();
        var timeout = TimeSpan.FromSeconds(command.CommandTimeout);
        while (true)
        {
            token.ThrowIfCancellationRequested();
            int rc = raw.sqlite3_exec(handle, command.CommandText);
            if (rc == raw.SQLITE_OK) return 0;
            if ((rc & 0xff) is not (raw.SQLITE_BUSY or raw.SQLITE_LOCKED))
            {
                SqliteException.ThrowExceptionForRC(rc, handle);
            }
            token.ThrowIfCancellationRequested();
            if (timeout != TimeSpan.Zero && clock.Elapsed >= timeout)
            {
                SqliteException.ThrowExceptionForRC(rc, handle);
            }
            WaitWithCancellation(TimeSpan.FromMilliseconds(sliceMs), token);
        }
    }
}
