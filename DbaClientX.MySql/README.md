# DBAClientX.MySql

MySQL and MariaDB client for .NET: queries, typed streaming, bulk inserts, transactions, table copies and estimated plans, built on MySqlConnector.

[![NuGet](https://img.shields.io/nuget/v/DBAClientX.MySql)](https://www.nuget.org/packages/DBAClientX.MySql) [![Downloads](https://img.shields.io/nuget/dt/DBAClientX.MySql)](https://www.nuget.org/packages/DBAClientX.MySql)

Part of the DbaClientX family. It depends on `DBAClientX.Core` and `MySqlConnector`, and targets `net472`, `net8.0` and `net10.0` (`net472` builds only on Windows). Source and issues: https://github.com/EvotecIT/DbaClientX

## Install

```bash
dotnet add package DBAClientX.MySql
```

## Quick start

```csharp
using DBAClientX;
using DBAClientX.Mapping;

using var mysql = new MySql();
var connectionString = MySql.BuildConnectionString(
    "mysql01", "app", "app_reader", Environment.GetEnvironmentVariable("APP_DB_PASSWORD") ?? "");

var users = await mysql.QueryAsListAsync(
    connectionString,
    "SELECT id, name FROM users WHERE active = @active ORDER BY id",
    DbaRecordMapper.For<UserRow>(),
    new Dictionary<string, object?> { ["@active"] = true });

foreach (var user in users)
{
    Console.WriteLine($"{user.Id} {user.Name}");
}

public sealed class UserRow
{
    public int Id { get; set; }
    public string Name { get; set; } = "";
}
```

`DbaRecordMapper.For<T>()` matches columns to properties by name, ignoring case. A hand-written `Func<IDataRecord, T>` that reads by ordinal is faster for hot paths.

## Connect

Most methods have two overloads: one that takes `host`, `database`, `username` and `password`, and one that takes a full MySqlConnector connection string.

- `MySql.BuildConnectionString(host, database, username, password, port, ssl)` enables pooling and sets `SslMode=Required`. Passing `ssl: false` throws.
- Connection strings must require TLS: `SslMode` has to be `Required`, `VerifyCA` or `VerifyFull`. A connection string without it is rejected with `ArgumentException` before anything is sent.
- `Use Procedure Bodies` is always rejected, and `AllowLoadLocalInfile` is accepted only by the bulk insert methods.
- `Ping` and `PingAsync` run `SELECT 1` and return `false` instead of throwing.

## Run commands

```csharp
using System.Data;

using var mysql = new MySql { ReturnType = ReturnType.DataTable };

var table = (DataTable?)await mysql.QueryAsync(connectionString, "SELECT id, name FROM users");
var count = await mysql.ExecuteScalarAsync(connectionString, "SELECT COUNT(*) FROM users");
await mysql.ExecuteNonQueryAsync(
    connectionString,
    "UPDATE users SET last_seen = UTC_TIMESTAMP() WHERE id = @id",
    new Dictionary<string, object?> { ["@id"] = 42 });
```

`Query`/`QueryAsync` return a `DataSet` unless `ReturnType` says otherwise (`DataTable`, `DataRow`, `PSObject` or `SingleValue`). Every command has a synchronous counterpart (`Query`, `ExecuteScalar`, `ExecuteNonQuery`). Pass `parameterTypes` with `MySqlDbType` values when a value needs an explicit type, for example a typed null.

## Stream rows

The streaming APIs are available on `net8.0` and `net10.0`.

```csharp
await foreach (var user in mysql.QueryStreamAsync(
    connectionString,
    "SELECT id, name FROM users ORDER BY id",
    DbaRecordMapper.For<UserRow>(),
    cancellationToken: cancellationToken))
{
    // One row in memory at a time.
}
```

- `QueryStreamAsync<T>` maps each row and keeps only the current one in memory. `QueryStreamAsync` without a mapper yields detached `DataRow` objects.
- `QueryReaderAsync` returns an owned, forward-only `DbaDataReader`. Disposing it closes the reader, the command and the connection the client opened. Use it for full reader control or to feed OfficeIMO.Data.Arrow.
- `ExecuteStoredProcedureStreamAsync` streams the rows a stored procedure returns.

## Stored procedures

```csharp
var result = await mysql.ExecuteStoredProcedureAsync(
    connectionString,
    "get_recent_users",
    new Dictionary<string, object?> { ["p_limit"] = 100 });
```

The command runs with `CommandType.StoredProcedure`, and every result set is read into the configured `ReturnType`. Pass `parameterDirections` for `Output` or `InputOutput` parameters; their values are written back into the parameters dictionary after the call.

## Read errors

A failed query, scalar or non-query call throws `DBAClientX.DbaQueryExecutionException`:

- `ProviderMessages` holds what the server reported: the error number, SQLSTATE and text, with the same `ERROR 1054 (42S22)` heading the mysql client prints.
- `ProviderErrorKind` classifies the failure the same way on every provider, for example `AuthenticationFailed`, `DatabaseUnavailable` or `ValueTooLong`. `ProviderErrorCode` and `ProviderSqlState` carry the native values.
- Set `RedactProviderMessages = true` on the client to keep server text out of exceptions that end up in logs; the error code, SQLSTATE and classification are kept. This covers `DbaQueryExecutionException` only; the provider exceptions that streams throw are not changed.

The MySQL client does not raise `ProviderMessageReceived`. The streaming APIs (`QueryStreamAsync` and its typed variant) throw MySqlConnector's own exception, such as `MySqlException`, instead of `DbaQueryExecutionException`, and report cancellation as `OperationCanceledException`.

## Transactions

```csharp
await mysql.RunInTransactionAsync(connectionString, async (client, token) =>
{
    await client.ExecuteNonQueryAsync(connectionString,
        "UPDATE accounts SET balance = balance - 10 WHERE id = 1",
        useTransaction: true, cancellationToken: token);
    await client.ExecuteNonQueryAsync(connectionString,
        "UPDATE accounts SET balance = balance + 10 WHERE id = 2",
        useTransaction: true, cancellationToken: token);
});
```

`RunInTransaction` and `RunInTransactionAsync` commit when the delegate returns and roll back when it throws. The default isolation level is `ReadCommitted`. For manual control use `BeginTransactionAsync`, `CommitAsync` and `RollbackAsync`. A client holds one transaction at a time; commands join it with `useTransaction: true` and the same connection details, and a different connection string throws `DbaTransactionException`.

## Bulk insert

```csharp
await mysql.BulkInsertAsync(
    connectionString + ";AllowLoadLocalInfile=true", table, "app.users_import", batchSize: 5000);
```

`BulkInsert` and `BulkInsertAsync` write a `DataTable` with `MySqlBulkCopy`, which uses `LOAD DATA LOCAL INFILE`:

- The connection string must allow it with `AllowLoadLocalInfile=true` (the host/database overloads add it), and the server must permit `local_infile`.
- The destination is `table` or `database.table` and must use InnoDB. The write always runs in a transaction (its own, or the client's with `useTransaction: true`), and conversion warnings fail the insert instead of committing coerced values.
- Columns are matched by the `DataTable` column names. `bulkCopyTimeout` is in seconds, and the default is no timeout.

## Copy tables

`MySqlTableCopyAdapter` is the MySQL source and destination for the provider-neutral `DbaTableCopyEngine`, which copies in keyset pages and can verify content and commit checkpoints with each page. Checkpoints are stored in `DbaClientX_TableCopyCheckpoints` in the current database. Atomic checkpoints require InnoDB for both the destination and the checkpoint table, and nontransactional destinations are rejected before any row is cleared or written. `ReadConsistency = DbaTableCopyReadConsistency.Snapshot` reads the source in one repeatable-read transaction.

`DECIMAL` values beyond `System.Decimal` precision, up to MySQL's 65 digits, are carried losslessly to compatible native destinations. Explicit auto-increment values at or above the destination's next value are rejected in a clearing copy, because even a rolled-back insert advances that counter.

## Read metadata

`GetDatabases`, `GetTables`, `GetColumns`, `GetIndexes`, `GetForeignKeys` and `GetRoutines` take a connection string and an optional schema or table filter, and return the same provider-neutral types as the other DbaClientX providers.

## Retry transient failures

Commands run once by default. With `CommandRetryMode = CommandRetryMode.ReplaySafe`, the client retries deadlocks, lock wait timeouts, too many connections and failed host connections, up to `MaxRetryAttempts` with exponential backoff from `RetryDelay`. Commands inside a transaction are never replayed. The [Core README](https://github.com/EvotecIT/DbaClientX/blob/master/DbaClientX.Core/README.md) describes the retry policy in full.

## Estimated query plans

`ExplainQueryPlan` and `ExplainQueryPlanAsync` capture a native `SELECT` or `WITH` plan without running the statement:

```csharp
using DBAClientX.QueryPlans;
using MySqlConnector;

var plan = await mysql.ExplainQueryPlanAsync(
    connectionString,
    "SELECT u.id FROM users AS u WHERE u.id = @id",
    new Dictionary<string, object?> { ["id"] = 42 },
    new Dictionary<string, MySqlDbType> { ["id"] = MySqlDbType.Int32 },
    cancellationToken);

foreach (var step in plan.Steps)
{
    Console.WriteLine($"{step.Detail}: native name={step.Table}, rows examined={step.Estimates?.RowsRead}");
}
```

- Named `@name` and `?name` parameters use the normal MySqlConnector binding, including typed nulls. Scripts, executable comments, positional parameters and `EXPLAIN`/`ANALYZE` controls are rejected.
- Capture uses a separate, unpooled TLS connection in a read-only transaction. It leaves the client's own transaction alone and never replays the command. `CommandTimeout` controls capture, falling back to the connection string's command timeout; starting and closing the transaction each have a five-second deadline, and native cancellation two seconds.
- MySQL and MariaDB reject `EXPLAIN` of writes in read-only transactions, so only `SELECT`/`WITH` is supported. Sessions with `NO_BACKSLASH_ESCAPES` or `ANSI_QUOTES` are rejected because those modes change how the statement is read. `EXPLAIN` can still take metadata locks and call optimizer functions.

`MySqlQueryPlanParser.Parse(sql, explainJson, format)` imports a plan offline; pass `MySqlQueryPlanFormat.MySqlJsonV1` or `MySqlQueryPlanFormat.MariaDbJson`. The reader handles nested loops, materialized subqueries, unions, ordering and window groups, and rejects other JSON versions, runtime `ANALYZE` counters, duplicate properties and unknown wrappers. Documents are limited to 16,777,216 characters, 128 nesting levels and 4096 operators. IDs are assigned in preorder, not taken from `select_id`.

Native `table_name` can be an alias or a generated name such as `<derived2>`; it is kept as is. MySQL `rows_examined_per_scan` and MariaDB `rows` populate `RowsRead`, and query-block `query_cost` populates `SubtreeCost`. `OutputRows` and `TableRows` stay unknown, because `rows_produced_per_join` and `prefix_cost` describe a cumulative join prefix; they remain in `Detail`. `FullScans` and `QueryPlanAssert` are SQLite-only and reject MySQL plans.

## See also

- [.NET guide](https://github.com/EvotecIT/DbaClientX/blob/master/docs/dotnet-guide.md): querying, streaming, the query builder and paging
- [Verified and resumable table copies](https://github.com/EvotecIT/DbaClientX/blob/master/docs/table-copy.md)
- [Data movement](https://github.com/EvotecIT/DbaClientX/blob/master/docs/data-movement.md)
- [DBAClientX.Core](https://github.com/EvotecIT/DbaClientX/blob/master/DbaClientX.Core/README.md): mapping, errors, retries and diagnostics
- [DbaClientX repository](https://github.com/EvotecIT/DbaClientX)
