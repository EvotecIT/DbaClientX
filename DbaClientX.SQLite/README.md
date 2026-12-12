# DBAClientX.SQLite

SQLite client for .NET: queries, typed streaming, transactions, sessions with prepared commands, online backups, integrity checks and maintenance, built on Microsoft.Data.Sqlite.

[![NuGet](https://img.shields.io/nuget/v/DBAClientX.SQLite)](https://www.nuget.org/packages/DBAClientX.SQLite) [![Downloads](https://img.shields.io/nuget/dt/DBAClientX.SQLite)](https://www.nuget.org/packages/DBAClientX.SQLite)

Part of the DbaClientX family. It depends on `DBAClientX.Core`, `Microsoft.Data.Sqlite` and `SQLitePCLRaw.bundle_e_sqlite3`, which ships the native SQLite library, and targets `net472`, `net8.0` and `net10.0` (`net472` builds only on Windows and restores the `win-x64` native library). The `net8.0` and `net10.0` builds are marked AOT-compatible. Source and issues: https://github.com/EvotecIT/DbaClientX

## Install

```bash
dotnet add package DBAClientX.SQLite
```

## Quick start

```csharp
using DBAClientX;
using DBAClientX.Mapping;

using var sqlite = new SQLite();

await sqlite.ExecuteNonQueryAsync("app.db",
    "CREATE TABLE IF NOT EXISTS Users (Id INTEGER PRIMARY KEY, Name TEXT NOT NULL)");
await sqlite.ExecuteNonQueryAsync("app.db",
    "INSERT INTO Users (Name) VALUES (@name)",
    new Dictionary<string, object?> { ["@name"] = "Alice" });

var users = await sqlite.QueryAsListAsync("app.db",
    "SELECT Id, Name FROM Users ORDER BY Id",
    DbaRecordMapper.For<UserRow>());

foreach (var user in users)
{
    Console.WriteLine($"{user.Id} {user.Name}");
}

public sealed class UserRow
{
    public long Id { get; set; }
    public string Name { get; set; } = "";
}
```

`DbaRecordMapper.For<T>()` matches columns to properties by name, ignoring case, and converts SQLite's text dates, enums and GUIDs. A hand-written `Func<IDataRecord, T>` that reads by ordinal is faster for hot paths.

## Connect

Methods take a database path (`app.db`, a full path or a `file:` URI) and create the file when it does not exist. Methods ending in `WithConnectionString` take a full Microsoft.Data.Sqlite connection string instead and keep its mode, cache, pooling, timeout, password, foreign-key, trigger and VFS settings:

```csharp
using Microsoft.Data.Sqlite;

var connectionString = new SqliteConnectionStringBuilder
{
    DataSource = "app.db",
    Mode = SqliteOpenMode.ReadWrite,
    Cache = SqliteCacheMode.Shared,
    Pooling = false,
    DefaultTimeout = 15
}.ConnectionString;

await sqlite.ExecuteNonQueryWithConnectionStringAsync(
    connectionString,
    "UPDATE Users SET Name = @name WHERE Id = @id",
    new Dictionary<string, object?> { ["@name"] = "Alice", ["@id"] = 1 });
```

- `SQLite.BuildConnectionString(database)` disables pooling, so file and `:memory:` databases do not outlive the operation. `BuildReadOnlyConnectionString(database)` opens the file read-only.
- Operational connections wait up to `BusyTimeoutMs` (5000 ms by default) for a lock. Set it to `0` to keep the provider default.
- `Ping` and `PingAsync` run a trivial query and return `false` instead of throwing.

## Run commands

```csharp
using System.Data;

using var sqlite = new SQLite { ReturnType = ReturnType.DataTable };

var table = (DataTable?)await sqlite.QueryAsync("app.db", "SELECT Id, Name FROM Users");
var count = await sqlite.ExecuteScalarAsync("app.db", "SELECT COUNT(*) FROM Users");
```

`Query`/`QueryAsync` return a `DataSet` unless `ReturnType` says otherwise (`DataTable`, `DataRow`, `PSObject` or `SingleValue`). Every command has a synchronous counterpart. Pass `parameterTypes` with `SqliteType` values when a value needs an explicit storage class.

Microsoft.Data.Sqlite runs a started statement to completion even when its token is canceled. DbaClientX interrupts the running statement instead (`sqlite3_interrupt`) when an async command, query or stream owns its connection. It does not interrupt inside the client's own transaction, or on a connection where SQL `BEGIN` or `SAVEPOINT` opened one, because SQLite can roll back earlier writes when it interrupts; there cancellation waits for the statement to finish.

## Stream rows

The streaming APIs are available on `net8.0` and `net10.0`.

```csharp
await foreach (var user in sqlite.QueryStreamAsync(
    "app.db",
    "SELECT Id, Name FROM Users ORDER BY Id",
    DbaRecordMapper.For<UserRow>(),
    cancellationToken: cancellationToken))
{
    // One row in memory at a time.
}
```

- `QueryStreamAsync<T>` maps each row and keeps only the current one in memory. `QueryStreamWithConnectionStringAsync<T>` does the same for a connection string, such as a shared in-memory database.
- `QueryStreamAsync` without a mapper yields detached `DataRow` objects. SQLite columns can mix storage classes, so when a later row needs a wider column type the stream continues with rows from a new `DataTable`; don't assume every row shares the first row's `Table`.
- `QueryReadOnlyStreamAsync<T>` streams from a read-only connection (see [Read-only access](https://github.com/EvotecIT/DbaClientX/blob/master/DbaClientX.SQLite/README.md#read-only-access)).
- `QueryReaderAsync` returns an owned, forward-only `DbaDataReader`. Disposing it closes the reader, the command and the connection the client opened.

## Read errors

A failed query, scalar or non-query call throws `DBAClientX.DbaQueryExecutionException`:

- `ProviderMessages` holds SQLite's error message, and `ProviderErrorCode` its result code.
- `ProviderErrorKind` classifies the failure the same way on every provider. SQLite adds `DatabaseBusy` (`SQLITE_BUSY`), `StaleSnapshot` (`SQLITE_BUSY_SNAPSHOT`), `DatabaseLocked` (`SQLITE_LOCKED`), `ReadOnlyDatabase` (`SQLITE_READONLY`) and `StorageFull` (`SQLITE_FULL`).
- Set `RedactProviderMessages = true` on the client to keep message text out of exceptions that end up in logs; the code and classification are kept. This covers `DbaQueryExecutionException` only; the provider exceptions that streams throw are not changed.

The SQLite client does not raise `ProviderMessageReceived`. The streaming APIs (`QueryStreamAsync`, its typed variants and `QueryReadOnlyStreamAsync`) throw `SqliteException` instead of `DbaQueryExecutionException`, and report cancellation, including an interrupted statement, as `OperationCanceledException`.

## Transactions

```csharp
await sqlite.RunInTransactionAsync("app.db", async (client, token) =>
{
    await client.ExecuteNonQueryAsync("app.db",
        "UPDATE Accounts SET Balance = Balance - 10 WHERE Id = 1",
        useTransaction: true, cancellationToken: token);
    await client.ExecuteNonQueryAsync("app.db",
        "UPDATE Accounts SET Balance = Balance + 10 WHERE Id = 2",
        useTransaction: true, cancellationToken: token);
});
```

`RunInTransaction` and `RunInTransactionAsync` commit when the delegate returns and roll back when it throws. For manual control use `BeginTransactionAsync`, `CommitAsync` and `RollbackAsync`. A client holds one transaction at a time; commands join it with `useTransaction: true` and the same database. For many writes on one connection, [sessions and prepared commands](https://github.com/EvotecIT/DbaClientX/blob/master/DbaClientX.SQLite/README.md#sessions-and-prepared-commands) are faster.

Code that manages its own connection can call `OpenDbConnection(database)` and `BeginDbTransaction(connection, mode)`. `SQLiteTransactionMode.Immediate` (the default) reserves the writer slot at the start; `Deferred` waits until the first command, so a read snapshot does not block writers. Commands must set their `Transaction` to the returned transaction.

## Bulk insert

```csharp
await sqlite.BulkInsertAsync("app.db", table, "UsersImport", batchSize: 500);
```

`BulkInsert` and `BulkInsertAsync` write a `DataTable` in one transaction with prepared multi-row `INSERT` statements; `batchSize` sets the rows per statement. Columns are matched by the `DataTable` column names. Pass `useTransaction: true` to write inside the client's transaction, or use `BulkInsertWithConnectionStringAsync` for a connection string.

## Copy tables

`SQLiteTableCopyAdapter` is the SQLite source and destination for the provider-neutral `DbaTableCopyEngine`, which copies in keyset pages and can verify content and commit checkpoints with each page. It accepts a database path or a connection string. Checkpoints are stored in `DbaClientX_TableCopyCheckpoints`.

`ReadConsistency = DbaTableCopyReadConsistency.Snapshot` reads the source in one deferred read transaction; use WAL mode when writers must continue during the copy. `Serializable` begins an immediate transaction instead. Configure each adapter like a client, so schema preflight, snapshot reads and checkpoint commits get the same settings and registered functions:

```csharp
var adapter = new SQLiteTableCopyAdapter("app.db")
{
    CommandTimeout = 15,
    ConnectionOptions = sqlite.ConnectionOptions,
    ConfigureConnection = SQLiteUnicodeText.Register
};
```

## Read metadata

`GetDatabases`, `GetTables`, `GetColumns`, `GetIndexes`, `GetForeignKeys` and `GetRoutines` take a database path and an optional schema or table filter, and return the same provider-neutral types as the other DbaClientX providers. Each has a `WithConnectionString` variant.

## Retry transient failures

Commands, including result-returning batches and prepared scalars, run once by default. Set `CommandRetryMode = CommandRetryMode.ReplaySafe` on a dedicated client only when every command and callback is safe to repeat after partial success; the client then retries `SQLITE_BUSY`, `SQLITE_LOCKED` and `SQLITE_IOERR` up to `MaxRetryAttempts` with exponential backoff from `RetryDelay`. Commands inside a transaction, including one opened with SQL `BEGIN` or `SAVEPOINT`, are never replayed.

`SqliteTransientRetry.Run` and `RunAsync` apply the same classification to your own code, and report each attempt with its SQLite error code. The [Core README](https://github.com/EvotecIT/DbaClientX/blob/master/DbaClientX.Core/README.md) describes the retry policy in full.

## Estimated query plans

`ExplainQueryPlanAsync` returns the plan SQLite chooses for one statement (`EXPLAIN QUERY PLAN`) as `DbaQueryPlan` steps, without running it. `QueryPlanAssert` checks it in any test framework:

```csharp
using DBAClientX.QueryPlans;

var plan = await sqlite.ExplainQueryPlanAsync("app.db",
    "SELECT Id FROM Users WHERE Name = @name",
    new Dictionary<string, object?> { ["@name"] = "Alice" });
QueryPlanAssert.NoFullScan(plan, "Users");
```

The database is opened read-only, and connections run `ConfigureConnection`, so statements that use registered functions or collations can be explained. Every named parameter needs a value. Plans depend on data and statistics: `ReadPlannerStatisticsAsync` reads `sqlite_stat1` from a production-sized database and `WritePlannerStatisticsAsync` seeds a small test database with it, so the test plans like production. `GetQueryColumns(database, query)` returns the column names and declared types of a statement's first result without running it. SQLite 3.24 or later is required; the bundled library is newer.

## Connection profiles

`ConnectionOptions` applies the same pragmas and pooling to commands, sessions, transactions, bulk operations and diagnostics. `ConfigureConnection` runs on every connection after those pragmas and before the first command, for example to register functions and collations:

```csharp
var sqlite = new SQLite
{
    CommandTimeout = 15,
    ConnectionOptions = new SQLiteConnectionOptions
    {
        Pooling = true,
        BusyTimeoutMs = 1000,
        EnableWriteAheadLogging = true,
        UseNormalSynchronousMode = true,
        EnableForeignKeys = true
    },
    ConfigureConnection = SQLiteUnicodeText.Register
};
```

- Profiles are copied when assigned or read. Configure a client before starting operations; to change future connections, change a copy and assign it back. A null profile keeps the ordinary command defaults, and a null `Pooling` keeps the connection string's choice.
- A busy timeout passed to a method wins over the profile's `BusyTimeoutMs`, which wins over the client's `BusyTimeoutMs`. A connection-string timeout is kept when neither the method nor the profile sets one.
- `CommandTimeout` is in seconds and applies to statements and provider-created transaction commands; `0` disables it, and `ResetCommandTimeout()` restores the provider, connection-string or callback default. SQLite lock waits can still block for the busy-timeout interval, so choose one that fits the application's response budget.
- Register functions or collations used by expression indexes, views or triggers on every connection that touches them, including other tools. The callback must be thread-safe when the client opens connections concurrently.
- Native backups keep their own backup options and unpooled connections.

## Read-only access

`QueryReadOnlyAsync`, `QueryReadOnlyAsListAsync` and `QueryReadOnlyStreamAsync<T>` open the file with `Mode=ReadOnly`: a missing file is reported instead of created, and a statement that writes fails with `SQLITE_READONLY`. They do not take a write connection, so they suit reporting next to a writing service.

```csharp
await foreach (var row in sqlite.QueryReadOnlyStreamAsync(
    "app.db", "SELECT Id, Name FROM Users", DbaRecordMapper.Values(), cancellationToken: cancellationToken))
{
    // row is object?[], with DBNull replaced by null
}
```

A profile with `ReadOnly = true` applies the same mode to every connection; it requires a file-backed database and skips the journal, synchronous and checkpoint write pragmas.

## File URIs and long paths

On Windows, long database paths use extended-length filenames and the locking-capable `win32-longpath` VFS, so SQLite can also open the journal and WAL files. This applies to path, connection-string, session, backup, diagnostics and table-copy methods. An explicit `vfs` in the connection string or URI takes precedence.

- Use SQLite's case-sensitive URI spelling: lowercase `file:`, option names such as `mode`, `cache` and `vfs`, and values such as `memory` or `shared`. `FILE:items.db` is an ordinary filename on POSIX.
- URI authorities must be empty or exactly `localhost`; pass Windows network shares as ordinary UNC filenames.
- File URIs keep `mode`, `cache` and native options such as `immutable=1`. Repeated options follow SQLite's order: `mode=memory&mode=rwc` selects a disk database, and `mode=ro&mode=rwc` is rejected. Explicit connection-string settings override URI options.
- Escaped URI names and named in-memory targets keep separate shared-memory databases apart. Copy and backup guards resolve file and directory links, `..` and drive or UNC aliases before changing a destination, and follow the provider's `DataDirectory` behavior.
- Diagnostics `FullPath` and backup result paths report the resolved filesystem target (on macOS `/var` may appear as `/private/var`); diagnostics `Database` keeps the caller's input.

## Sessions and prepared commands

A session keeps one connection open for related commands. Prepared commands are parsed once, and each call only rebinds values by position, which is the fastest way to write many rows:

```csharp
using var session = sqlite.OpenSession("app.db");
session.RunInTransaction(tx =>
{
    using var insert = tx.PrepareInsert("Users", "Id", "Name", "Status");
    foreach (var user in newUsers)
    {
        insert.ExecuteNonQuery(user.Id, user.Name, user.Status); // null -> NULL, enum -> integer
    }
});

// Any statement with named parameters, for example an insert that returns the new key:
using var addRun = session.Prepare("INSERT INTO Runs (RunId) VALUES ($runId); SELECT last_insert_rowid();", "$runId");
long runKey = (long)addRun.ExecuteScalar("run-42")!;
```

`OpenSessionAsync` returns the async equivalent. A session and its prepared commands run one at a time: don't execute them concurrently or dispose the session while a command runs. Canceling an async session command interrupts the running statement outside a transaction; inside one, cancellation waits for the statement, because an interrupt can roll back earlier writes.

## Back up a database

```csharp
SqliteBackupResult result = await sqlite.BackupDatabaseAsync(
    "app.db",
    "backups/app.db",
    SqliteBackupMethod.Auto,
    new SqliteBackupOptions { OverwriteDestination = true, PagesPerStep = 4096 },
    new Progress<SqliteBackupProgress>(p => Console.WriteLine($"{p.PercentComplete:F0}%")),
    cancellationToken);
// result.Method is Snapshot for a WAL database and Incremental otherwise.
```

`BackupDatabase` and `BackupDatabaseAsync` use SQLite's online backup API. With `SqliteBackupMethod.Auto` they read the journal mode through `PRAGMA journal_mode` and choose:

- **Snapshot** (`BackupDatabaseSnapshotAsync`) for a WAL database. The copy holds the database as it was when the backup started and completes while other connections write. Meanwhile the WAL keeps what is written, and a `FULL`, `RESTART` or `TRUNCATE` checkpoint waits for the backup (for the checkpointing connection's busy timeout, with writers waiting behind it).
- **Incremental** (`BackupDatabaseIncrementalAsync`) for any other database. It releases the source between steps, but every change by another connection restarts it, so it suits a rollback-journal database (where a snapshot would keep writers from committing until the copy ends), writes that pause long enough for a whole copy, or a database that is not being written.

Pass `Snapshot` or `Incremental` to choose explicitly. A rollback-journal database that is written continuously needs WAL mode to be backed up online. An existing destination is refused unless `OverwriteDestination` is set, and a failed copy deletes its partial destination by default (`DeleteDestinationOnFailure`).

## Maintenance

```csharp
await sqlite.PrepareForShutdownAsync("app.db", new SqliteShutdownMaintenanceOptions
{
    CheckpointMode = SqliteCheckpointMode.Truncate,
    OptimizeAfterCheckpoint = true
});
```

`CheckpointAsync` runs `PRAGMA wal_checkpoint` in the chosen mode, `OptimizeAsync` runs `PRAGMA optimize`, and `PrepareForShutdownAsync` does both as best-effort work for a graceful application shutdown.

For a service that can defer maintenance, inspect the checkpoint result and give planner optimization a time budget.

```csharp
var checkpoint = await sqlite.CheckpointWithResultAsync("app.db", SqliteCheckpointMode.Passive, cancellationToken);
Console.WriteLine($"Busy {checkpoint.Busy}, frames {checkpoint.CheckpointedFrames}/{checkpoint.LogFrames}");

var optimization = await sqlite.OptimizeWithBudgetAsync("app.db", TimeSpan.FromSeconds(2), cancellationToken);
if (optimization.BudgetExpired)
{
    Console.WriteLine($"Optimization exceeded its budget after {optimization.Elapsed}.");
}
```

A passive checkpoint can leave WAL frames behind while readers are active, even with a clear busy flag. SQLite reports -1 for both counts when there is no WAL. A blocking checkpoint can return a busy flag when a writer prevents completion.

Budget expiry requests cancellation and waits for SQLite to unwind. Connection setup, file I/O and rollback can extend elapsed time. Some statistics may already have changed. Caller cancellation still throws and provider failures still surface. Budgeted optimization uses a fresh unpooled connection. It checks the main database for substantial table growth or shrinkage and retains the temporary SQLite analysis limit. The existing `OptimizeAsync` keeps the configured pooling policy and ordinary optimization scope.

## Integrity checks and diagnostics

```csharp
var check = await sqlite.CheckIntegrityAsync("app.db", fullCheck: true, cancellationToken: cancellationToken);
if (!check.IsHealthy)
{
    foreach (var issue in check.Issues) Console.WriteLine(issue);
}
```

`CheckIntegrityAsync` runs `PRAGMA quick_check`, or `PRAGMA integrity_check` with `fullCheck: true`, on a dedicated thread so the synchronous provider call cannot block an async caller, and cancellation interrupts it. A full check looks up every index entry for every row, so its connection gets a larger page cache: `IntegrityCheckCacheKibibytes`, 256 MiB by default, allocated only as pages are read and released when the check ends. Set it to `0` to keep the connection's own cache size.

`CollectDiagnosticsAsync` opens the file read-only and returns a `SqliteDatabaseDiagnostics` snapshot: SQLite version, journal, synchronous, locking and auto-vacuum modes, page and freelist counts, schema and user versions, database, WAL and shared-memory file sizes, and the results of both `integrity_check` and `quick_check`. Because it runs a full integrity check, it reads the whole database.

## Unicode text and collations

SQLite's own `lower()`, `LIKE` and `NOCASE` fold ASCII only. `SQLiteUnicodeText.Register` adds invariant-culture `dbx_lower` and `dbx_upper` functions, a `DBX_NOCASE` collation and a `DBX_ORDINAL` collation:

```csharp
var sqlite = new SQLite { ConfigureConnection = SQLiteUnicodeText.Register };
var names = await sqlite.QueryReadOnlyAsListAsync(
    "app.db",
    "SELECT Name FROM Hosts WHERE dbx_lower(Name) = dbx_lower(@name) ORDER BY Name COLLATE DBX_NOCASE",
    reader => reader.GetString(0),
    new Dictionary<string, object?> { ["@name"] = "ŻÓŁW" });
```

`DBX_ORDINAL` (`SQLiteUnicodeText.OrdinalCollation`) compares raw text in .NET UTF-16 ordinal order, keeping case and whitespace. SQLite's UTF-8 `BINARY` order differs for pairs of supplementary and BMP characters. The callback uses provider-managed strings and can allocate.

## Search substrings with a trigram index

For large tables that are searched far more often than written, `CreateTrigramIndexAsync` builds an FTS5 trigram index that triggers keep current:

```csharp
using DBAClientX.QueryBuilder;

await sqlite.CreateTrigramIndexAsync("app.db", "HostsSearch", "Hosts", "Id", new[] { "Name", "Owner" });

var query = new Query().Select("Id", "Name").From("Hosts");
if (SQLiteTrigramSearch.CanMatch(text))
    query.WhereInRaw(SqlIdentifier.Quote(SqlDialect.SQLite, "Id"), SQLiteTrigramSearch.MatchingKeys("HostsSearch", text, "Name"));
else
    query.WhereContains("Name", text, TextFolding.Invariant); // needs SQLiteUnicodeText registered
```

Pass the same columns to `MatchingKeys` as the fallback searches; without a column list it searches every indexed column.

The key column must be the table's `INTEGER PRIMARY KEY` (or `rowid`), and searches need at least three characters. The index stores a copy of the indexed text and slows inserts noticeably, so measure before using it on write-heavy tables. After renaming the table or an indexed column, call `RebuildTrigramIndexAsync`; `DropTrigramIndexAsync` removes the index and its `_ai`, `_ad` and `_au` triggers.

## Declared category order

`SqlValueRank` sorts text categories in a declared order (for example `validation-failed`, `act`, `confirm`) without putting the values into SQL, and works in projections, offset ordering and keyset keys. Rank compilation is SQLite-only; other dialects throw `NotSupportedException`. When raw category text breaks ties after the rank, order and seek it under `DBX_ORDINAL` with `SQLiteUnicodeText` registered. Keyset keys stay non-null, and ranks are SQLite `long` values. The [.NET guide](https://github.com/EvotecIT/DbaClientX/blob/master/docs/dotnet-guide.md#declared-category-order-on-sqlite) has a full example.

## Measure write-lock contention

`SqliteWriteLockMetrics` publishes, through the `DbaClientX.SQLite` meter, how long immediate transactions wait for SQLite's single writer slot (`dbaclientx.sqlite.write_lock.wait`), how long they hold it (`dbaclientx.sqlite.write_lock.hold`) and how often they stay locked out (`dbaclientx.sqlite.write_lock.busy`). Measurements are tagged `db.name` with the file name only, and nothing is recorded unless a `MeterListener` or OpenTelemetry exporter listens.

## Load the native library from a custom directory

A host deployed as a native shared library on .NET 8 or later can load SQLite from its own directory before the first connection:

```csharp
SQLite.InitializeNativeLibraryDirectory(absoluteDeploymentDirectory);
```

Deploy the platform's bundled library (`e_sqlite3.dll`, `libe_sqlite3.so` or `libe_sqlite3.dylib`) in that trusted directory. The directory must be absolute; repeated calls with the same directory are allowed and a different one is rejected. The library stays loaded until the process exits, and the process DLL search path is not changed. Ordinary applications don't need this.

## See also

- [.NET guide](https://github.com/EvotecIT/DbaClientX/blob/master/docs/dotnet-guide.md): querying, streaming, the query builder and paging
- [Verified and resumable table copies](https://github.com/EvotecIT/DbaClientX/blob/master/docs/table-copy.md)
- [Data movement](https://github.com/EvotecIT/DbaClientX/blob/master/docs/data-movement.md)
- [DBAClientX.Core](https://github.com/EvotecIT/DbaClientX/blob/master/DbaClientX.Core/README.md): mapping, errors, retries, diagnostics and the query plan guard
- [DbaClientX repository](https://github.com/EvotecIT/DbaClientX)
