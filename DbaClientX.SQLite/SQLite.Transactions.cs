using System;
using System.Data;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;

namespace DBAClientX;

public partial class SQLite
{
    /// <summary>
    /// Starts a new transaction using a dedicated <see cref="SqliteConnection"/> targeting the provided database.
    /// </summary>
    public virtual void BeginTransaction(string database)
    {
        lock (_syncRoot)
        {
            EnsureTransactionStartAllowed(_transaction, _transactionInitializing);
            var connectionString = BuildOperationalConnectionString(database);
            var normalizedConnectionString = NormalizeConnectionString(connectionString);
            SqliteConnection? connection = null;
            SqliteTransaction? transaction = null;
            try
            {
                (connection, transaction) = CreateStartedTransaction(connectionString, isolationLevel: null);
                StoreStartedTransaction(
                    ref _transaction,
                    ref _transactionConnection,
                    ref _transactionConnectionString,
                    ref _transactionInitializing,
                    transaction,
                    connection,
                    normalizedConnectionString);
                connection = null;
                transaction = null;
            }
            finally
            {
                DisposeTransactionResources(transaction, connection);
            }
        }
    }

    /// <summary>
    /// Starts a new transaction using the provider default isolation semantics.
    /// </summary>
    public virtual void BeginTransaction(string database, IsolationLevel isolationLevel)
    {
        lock (_syncRoot)
        {
            EnsureTransactionStartAllowed(_transaction, _transactionInitializing);
            var connectionString = BuildOperationalConnectionString(database);
            var normalizedConnectionString = NormalizeConnectionString(connectionString);
            SqliteConnection? connection = null;
            SqliteTransaction? transaction = null;
            try
            {
                (connection, transaction) = CreateStartedTransaction(connectionString, isolationLevel);
                StoreStartedTransaction(
                    ref _transaction,
                    ref _transactionConnection,
                    ref _transactionConnectionString,
                    ref _transactionInitializing,
                    transaction,
                    connection,
                    normalizedConnectionString);
                connection = null;
                transaction = null;
            }
            finally
            {
                DisposeTransactionResources(transaction, connection);
            }
        }
    }

    /// <summary>
    /// Asynchronously starts a new transaction using a dedicated <see cref="SqliteConnection"/> targeting the provided database.
    /// </summary>
    public virtual async Task BeginTransactionAsync(string database, CancellationToken cancellationToken = default)
    {
        // Reserved outside the try: a rejected start must not release the reservation another caller holds.
        lock (_syncRoot)
        {
            ReserveTransactionStart(_transaction, ref _transactionInitializing);
        }

        SqliteConnection? connection = null;
        SqliteTransaction? transaction = null;
        try
        {
            var connectionString = BuildOperationalConnectionString(database);
            var normalizedConnectionString = NormalizeConnectionString(connectionString);

            (connection, transaction) = await CreateStartedTransactionAsync(
                connectionString,
                isolationLevel: null,
                cancellationToken).ConfigureAwait(false);

            lock (_syncRoot)
            {
                StoreStartedTransaction(
                    ref _transaction,
                    ref _transactionConnection,
                    ref _transactionConnectionString,
                    ref _transactionInitializing,
                    transaction,
                    connection,
                    normalizedConnectionString);
                connection = null;
                transaction = null;
            }
        }
        catch
        {
            lock (_syncRoot)
            {
                ReleaseTransactionStartReservationIfNeeded(_transaction, ref _transactionInitializing);
            }

            await DisposeTransactionResourcesAsync(transaction, connection).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Asynchronously starts a new transaction using the provider default isolation semantics.
    /// </summary>
    public virtual Task BeginTransactionAsync(string database, IsolationLevel isolationLevel, CancellationToken cancellationToken = default)
        => BeginTransactionAsyncCore(database, isolationLevel, cancellationToken);

    /// <summary>
    /// Runs the provided callback inside a SQLite transaction and commits on success.
    /// </summary>
    public virtual void RunInTransaction(
        string database,
        Action<SQLite> operation,
        IsolationLevel isolationLevel = IsolationLevel.ReadCommitted)
    {
        if (operation == null)
        {
            throw new ArgumentNullException(nameof(operation));
        }

        RunInTransaction(
            database,
            client =>
            {
                operation(client);
                return true;
            },
            isolationLevel);
    }

    /// <summary>
    /// Runs the provided callback inside a SQLite transaction and commits on success.
    /// </summary>
    public virtual TResult RunInTransaction<TResult>(
        string database,
        Func<SQLite, TResult> operation,
        IsolationLevel isolationLevel = IsolationLevel.ReadCommitted)
    {
        if (operation == null)
        {
            throw new ArgumentNullException(nameof(operation));
        }

        return ExecuteInTransaction(
            () => BeginTransaction(database, isolationLevel),
            () => operation(this),
            Commit,
            Rollback,
            () => IsInTransaction);
    }

    /// <summary>
    /// Runs the provided asynchronous callback inside a SQLite transaction and commits on success.
    /// </summary>
    public virtual Task RunInTransactionAsync(
        string database,
        Func<SQLite, CancellationToken, Task> operation,
        IsolationLevel isolationLevel = IsolationLevel.ReadCommitted,
        CancellationToken cancellationToken = default)
    {
        if (operation == null)
        {
            throw new ArgumentNullException(nameof(operation));
        }

        return RunInTransactionAsync(
            database,
            async (client, token) =>
            {
                await operation(client, token).ConfigureAwait(false);
                return true;
            },
            isolationLevel,
            cancellationToken);
    }

    /// <summary>
    /// Runs the provided asynchronous callback inside a SQLite transaction and commits on success.
    /// </summary>
    public virtual async Task<TResult> RunInTransactionAsync<TResult>(
        string database,
        Func<SQLite, CancellationToken, Task<TResult>> operation,
        IsolationLevel isolationLevel = IsolationLevel.ReadCommitted,
        CancellationToken cancellationToken = default)
    {
        if (operation == null)
        {
            throw new ArgumentNullException(nameof(operation));
        }

        return await ExecuteInTransactionAsync(
            token => BeginTransactionAsync(database, isolationLevel, token),
            token => operation(this, token),
            CommitAsync,
            RollbackAsync,
            () => IsInTransaction,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Commits the currently active transaction.
    /// </summary>
    public virtual void Commit()
    {
        SqliteTransaction? tx;
        SqliteConnection? conn;
        lock (_syncRoot)
        {
            (tx, conn) = DetachTransactionState(
                ref _transaction,
                ref _transactionConnection,
                ref _transactionConnectionString,
                ref _transactionInitializing,
                requireActiveTransaction: true);
        }

        try
        {
            tx!.Commit();
        }
        catch (Exception ex)
        {
            SqliteWriteLockMetrics.CommitFailed(tx, ex);
            throw;
        }
        finally
        {
            DisposeTransactionResources(tx, conn);
        }
    }

    /// <summary>
    /// Asynchronously commits the currently active transaction.
    /// </summary>
    public virtual async Task CommitAsync(CancellationToken cancellationToken = default)
    {
        SqliteTransaction? tx;
        SqliteConnection? conn;
        lock (_syncRoot)
        {
            (tx, conn) = DetachTransactionState(
                ref _transaction,
                ref _transactionConnection,
                ref _transactionConnectionString,
                ref _transactionInitializing,
                requireActiveTransaction: true);
        }

        try
        {
#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER || NET5_0_OR_GREATER
            await tx!.CommitAsync(cancellationToken).ConfigureAwait(false);
#else
            await Task.Yield();
            tx!.Commit();
#endif
        }
        catch (Exception ex)
        {
            SqliteWriteLockMetrics.CommitFailed(tx, ex);
            throw;
        }
        finally
        {
            await DisposeTransactionResourcesAsync(tx, conn).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Rolls back the currently active transaction.
    /// </summary>
    public virtual void Rollback()
    {
        SqliteTransaction? tx;
        SqliteConnection? conn;
        lock (_syncRoot)
        {
            (tx, conn) = DetachTransactionState(
                ref _transaction,
                ref _transactionConnection,
                ref _transactionConnectionString,
                ref _transactionInitializing,
                requireActiveTransaction: true);
        }

        try
        {
            tx!.Rollback();
        }
        finally
        {
            DisposeTransactionResources(tx, conn);
        }
    }

    /// <summary>
    /// Asynchronously rolls back the currently active transaction.
    /// </summary>
    public virtual async Task RollbackAsync(CancellationToken cancellationToken = default)
    {
        SqliteTransaction? tx;
        SqliteConnection? conn;
        lock (_syncRoot)
        {
            (tx, conn) = DetachTransactionState(
                ref _transaction,
                ref _transactionConnection,
                ref _transactionConnectionString,
                ref _transactionInitializing,
                requireActiveTransaction: true);
        }

        try
        {
#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER || NET5_0_OR_GREATER
            await tx!.RollbackAsync(cancellationToken).ConfigureAwait(false);
#else
            await Task.Yield();
            tx!.Rollback();
#endif
        }
        finally
        {
            await DisposeTransactionResourcesAsync(tx, conn).ConfigureAwait(false);
        }
    }

    private void DisposeTransaction()
    {
        lock (_syncRoot)
        {
            DisposeTransactionLocked();
        }
    }

    private void DisposeTransactionLocked()
    {
        var (transaction, connection) = DetachTransactionState(
            ref _transaction,
            ref _transactionConnection,
            ref _transactionConnectionString,
            ref _transactionInitializing);

        TryRollbackDbTransactionOnDispose(transaction);
        DisposeTransactionResources(transaction, connection);
    }

    private async ValueTask DisposeTransactionAsync()
    {
        SqliteTransaction? transaction;
        SqliteConnection? connection;
        lock (_syncRoot)
        {
            (transaction, connection) = DetachTransactionState(
                ref _transaction,
                ref _transactionConnection,
                ref _transactionConnectionString,
                ref _transactionInitializing);
        }

        await TryRollbackDbTransactionOnDisposeAsync(transaction).ConfigureAwait(false);
        await DisposeTransactionResourcesAsync(transaction, connection).ConfigureAwait(false);
    }

    /// <summary>
    /// Attempts to roll back an active provider transaction during disposal, ignoring rollback failures so cleanup can continue.
    /// </summary>
    protected virtual void TryRollbackDbTransactionOnDispose(SqliteTransaction? transaction)
    {
        if (transaction == null)
        {
            return;
        }

        try
        {
            transaction.Rollback();
        }
        catch
        {
        }
    }

    /// <summary>
    /// Attempts to asynchronously roll back an active provider transaction during disposal, ignoring rollback failures so cleanup can continue.
    /// </summary>
    protected virtual async Task TryRollbackDbTransactionOnDisposeAsync(SqliteTransaction? transaction)
    {
        if (transaction == null)
        {
            return;
        }

        try
        {
#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER || NET5_0_OR_GREATER
            await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
#else
            await Task.Yield();
            transaction.Rollback();
#endif
        }
        catch
        {
        }
    }

    /// <summary>
    /// Disposes SQLite transaction resources created for the current operation.
    /// </summary>
    protected virtual void DisposeTransactionResources(SqliteTransaction? transaction, SqliteConnection? connection)
    {
        SqliteWriteLockMetrics.EndedHolding(transaction);
        DisposeResourcePair(transaction, DisposeDbTransaction, connection, DisposeDbConnection);
    }

    /// <summary>
    /// Asynchronously disposes SQLite transaction resources created for the current operation.
    /// </summary>
    protected virtual ValueTask DisposeTransactionResourcesAsync(SqliteTransaction? transaction, SqliteConnection? connection)
    {
        SqliteWriteLockMetrics.EndedHolding(transaction);
        return DisposeResourcePairAsync(transaction, DisposeDbTransactionAsync, connection, DisposeDbConnectionAsync);
    }

    // Microsoft.Data.Sqlite begins a deferred transaction only for ReadUncommitted; every other level reserves the writer.
    private static bool ReservesWriter(IsolationLevel? isolationLevel) => isolationLevel != IsolationLevel.ReadUncommitted;

    private static SqliteTransaction BeginMeasured(SqliteConnection connection, IsolationLevel? isolationLevel, Func<SqliteTransaction> begin)
    {
        if (!ReservesWriter(isolationLevel)) return begin();
        string database = SqliteWriteLockMetrics.DatabaseName(connection);
        long beginning = System.Diagnostics.Stopwatch.GetTimestamp();
        try
        {
            var transaction = begin();
            long begun = System.Diagnostics.Stopwatch.GetTimestamp();
            SqliteWriteLockMetrics.BeganHolding(transaction, database, begun);
            SqliteWriteLockMetrics.RecordWait(database, beginning, begun);
            return transaction;
        }
        catch (Exception ex)
        {
            SqliteWriteLockMetrics.RecordIfBusy(database, ex);
            throw;
        }
    }

    private static async Task<SqliteTransaction> BeginMeasuredAsync(SqliteConnection connection, IsolationLevel? isolationLevel, Func<Task<SqliteTransaction>> begin)
    {
        if (!ReservesWriter(isolationLevel)) return await begin().ConfigureAwait(false);
        string database = SqliteWriteLockMetrics.DatabaseName(connection);
        long beginning = System.Diagnostics.Stopwatch.GetTimestamp();
        try
        {
            var transaction = await begin().ConfigureAwait(false);
            long begun = System.Diagnostics.Stopwatch.GetTimestamp();
            SqliteWriteLockMetrics.BeganHolding(transaction, database, begun);
            SqliteWriteLockMetrics.RecordWait(database, beginning, begun);
            return transaction;
        }
        catch (Exception ex)
        {
            SqliteWriteLockMetrics.RecordIfBusy(database, ex);
            throw;
        }
    }

    /// <inheritdoc />
    protected override bool IsTransient(Exception ex) =>
        SqliteTransientRetry.IsTransient(ex);

    /// <inheritdoc />
    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            DisposeTransaction();
        }

        base.Dispose(disposing);
    }

    /// <inheritdoc />
    protected override async ValueTask DisposeAsyncCore()
    {
        await DisposeTransactionAsync().ConfigureAwait(false);
    }

    private async Task BeginTransactionAsyncCore(string database, IsolationLevel isolationLevel, CancellationToken cancellationToken)
    {
        // Reserved outside the try: a rejected start must not release the reservation another caller holds.
        lock (_syncRoot)
        {
            ReserveTransactionStart(_transaction, ref _transactionInitializing);
        }

        SqliteConnection? connection = null;
        SqliteTransaction? transaction = null;
        try
        {
            var connectionString = BuildOperationalConnectionString(database);
            var normalizedConnectionString = NormalizeConnectionString(connectionString);

            (connection, transaction) = await CreateStartedTransactionAsync(
                connectionString,
                isolationLevel,
                cancellationToken).ConfigureAwait(false);

            lock (_syncRoot)
            {
                StoreStartedTransaction(
                    ref _transaction,
                    ref _transactionConnection,
                    ref _transactionConnectionString,
                    ref _transactionInitializing,
                    transaction,
                    connection,
                    normalizedConnectionString);
                connection = null;
                transaction = null;
            }
        }
        catch
        {
            lock (_syncRoot)
            {
                ReleaseTransactionStartReservationIfNeeded(_transaction, ref _transactionInitializing);
            }

            await DisposeTransactionResourcesAsync(transaction, connection).ConfigureAwait(false);
            throw;
        }
    }

    private (SqliteConnection Connection, SqliteTransaction Transaction) CreateStartedTransaction(
        string connectionString,
        IsolationLevel? isolationLevel)
    {
        return SqliteTransientRetry.Run(() =>
        {
            SqliteConnection? connection = null;
            SqliteTransaction? transaction = null;
            try
            {
                connection = CreateConfiguredConnection(connectionString);
                OpenConnectionWithDiagnostics(connection);
                ApplyBusyTimeout(connection);
                ApplyConnectionConfiguration(connection, retainTimeoutUpdates: true);
                transaction = BeginMeasured(connection, isolationLevel, () => isolationLevel.HasValue
                    ? connection.BeginTransaction(isolationLevel.Value)
                    : connection.BeginTransaction());
                return (connection, transaction);
            }
            catch
            {
                DisposeTransactionResources(transaction, connection);
                throw;
            }
        }, CreateTransientRetryOptions());
    }

    private Task<(SqliteConnection Connection, SqliteTransaction Transaction)> CreateStartedTransactionAsync(
        string connectionString,
        IsolationLevel? isolationLevel,
        CancellationToken cancellationToken)
    {
        return SqliteTransientRetry.RunAsync(async retryToken =>
        {
            SqliteConnection? connection = null;
            SqliteTransaction? transaction = null;
            try
            {
                connection = CreateConfiguredConnection(connectionString);
                await AwaitWithCallerCancellationAsync(
                    () => OpenConnectionWithDiagnosticsAsync(connection, retryToken),
                    retryToken).ConfigureAwait(false);
                await ApplyBusyTimeoutAsync(connection, busyTimeoutMs: null, retryToken).ConfigureAwait(false);
                ApplyConnectionConfiguration(connection, retainTimeoutUpdates: true);
#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER || NET5_0_OR_GREATER
                transaction = await BeginMeasuredAsync(connection, isolationLevel, async () => isolationLevel.HasValue
                    ? (SqliteTransaction)await connection.BeginTransactionAsync(isolationLevel.Value, retryToken).ConfigureAwait(false)
                    : (SqliteTransaction)await connection.BeginTransactionAsync(retryToken).ConfigureAwait(false)).ConfigureAwait(false);
#else
                transaction = BeginMeasured(connection, isolationLevel, () => isolationLevel.HasValue
                    ? connection.BeginTransaction(isolationLevel.Value)
                    : connection.BeginTransaction());
#endif
                return (connection, transaction);
            }
            catch
            {
                await DisposeTransactionResourcesAsync(transaction, connection).ConfigureAwait(false);
                throw;
            }
        }, CreateTransientRetryOptions(), cancellationToken: cancellationToken);
    }

    /// <summary>
    /// Disposes a provider transaction created for the current operation.
    /// </summary>
    protected virtual void DisposeDbTransaction(SqliteTransaction transaction) => transaction.Dispose();

    /// <summary>
    /// Asynchronously disposes a provider transaction created for the current operation.
    /// </summary>
    protected virtual ValueTask DisposeDbTransactionAsync(SqliteTransaction transaction)
    {
#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER || NET5_0_OR_GREATER
        return transaction.DisposeAsync();
#else
        transaction.Dispose();
        return default;
#endif
    }

    /// <summary>
    /// Disposes a provider connection created for the current operation.
    /// </summary>
    protected virtual void DisposeDbConnection(SqliteConnection connection) => connection.Dispose();

    /// <summary>
    /// Asynchronously disposes a provider connection created for the current operation.
    /// </summary>
    protected virtual ValueTask DisposeDbConnectionAsync(SqliteConnection connection)
    {
#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER || NET5_0_OR_GREATER
        return connection.DisposeAsync();
#else
        connection.Dispose();
        return default;
#endif
    }
}
