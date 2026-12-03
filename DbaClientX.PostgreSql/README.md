# DBAClientX.PostgreSql

PostgreSQL client for .NET: queries, typed streaming, binary COPY bulk inserts, transactions, table copies and estimated plans, built on Npgsql.

[![NuGet](https://img.shields.io/nuget/v/DBAClientX.PostgreSql)](https://www.nuget.org/packages/DBAClientX.PostgreSql) [![Downloads](https://img.shields.io/nuget/dt/DBAClientX.PostgreSql)](https://www.nuget.org/packages/DBAClientX.PostgreSql)

Part of the DbaClientX family. It depends on `DBAClientX.Core` and `Npgsql`, and targets `net472`, `net8.0` and `net10.0` (`net472` builds only on Windows). Source and issues: https://github.com/EvotecIT/DbaClientX

## Install

```bash
dotnet add package DBAClientX.PostgreSql
```

## Quick start

```csharp
using DBAClientX;
using DBAClientX.Mapping;

using var pg = new PostgreSql();
var connectionString = PostgreSql.BuildConnectionString(
    "pg01", "app", "app_reader", Environment.GetEnvironmentVariable("APP_DB_PASSWORD") ?? "");

var users = await pg.QueryAsListAsync(
    connectionString,
    "SELECT id, name FROM public.users WHERE active = @active ORDER BY id",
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

Most methods have two overloads: one that takes `host`, `database`, `username` and `password`, and one that takes a full Npgsql connection string.

- `PostgreSql.BuildConnectionString(host, database, username, password, port, ssl)` enables pooling and sets `SSL Mode=Require`. Passing `ssl: false` throws.
- Connection strings must require TLS: `SSL Mode` has to be `Require`, `VerifyCA` or `VerifyFull`. A connection string without it is rejected with `ArgumentException` before anything is sent.
- `Ping` and `PingAsync` run `SELECT 1` and return `false` instead of throwing.

## Run commands

```csharp
using System.Data;

using var pg = new PostgreSql { ReturnType = ReturnType.DataTable };

var table = (DataTable?)await pg.QueryAsync(connectionString, "SELECT id, name FROM public.users");
var count = await pg.ExecuteScalarAsync(connectionString, "SELECT COUNT(*) FROM public.users");
await pg.ExecuteNonQueryAsync(
    connectionString,
    "UPDATE public.users SET last_seen = now() WHERE id = @id",
    new Dictionary<string, object?> { ["@id"] = 42 });
```

`Query`/`QueryAsync` return a `DataSet` unless `ReturnType` says otherwise (`DataTable`, `DataRow`, `PSObject` or `SingleValue`). Every command has a synchronous counterpart (`Query`, `ExecuteScalar`, `ExecuteNonQuery`). Pass `parameterTypes` with `NpgsqlDbType` values when a null or an array needs an explicit type.

## Stream rows

The streaming APIs are available on `net8.0` and `net10.0`.

```csharp
await foreach (var user in pg.QueryStreamAsync(
    connectionString,
    "SELECT id, name FROM public.users ORDER BY id",
    DbaRecordMapper.For<UserRow>(),
    cancellationToken: cancellationToken))
{
    // One row in memory at a time.
}
```

- `QueryStreamAsync<T>` maps each row and keeps only the current one in memory. `QueryStreamAsync` without a mapper yields detached `DataRow` objects.
- `QueryReaderAsync` returns an owned, forward-only `DbaDataReader`. Disposing it closes the reader, the command and the connection the client opened. Use it for full reader control or to feed OfficeIMO.Data.Arrow.
- `ExecuteStoredProcedureStreamAsync` streams the rows a procedure or function returns.

## Stored procedures

```csharp
var result = await pg.ExecuteStoredProcedureAsync(
    connectionString,
    "public.refresh_stats",
    new Dictionary<string, object?> { ["@days"] = 7 });
```

The command runs with `CommandType.StoredProcedure`, and every result set is read into the configured `ReturnType`. Pass `parameterDirections` for `Output` or `InputOutput` parameters; their values are written back into the parameters dictionary after the call.

## Read errors and server messages

A failed query, scalar or non-query call throws `DBAClientX.DbaQueryExecutionException`:

- `ProviderMessages` holds what the server reported: message text, SQLSTATE, severity, and PostgreSQL's detail, hint and position.
- `ProviderErrorKind` classifies the failure the same way on every provider, for example `MissingTable`, `UniqueViolation` or `Deadlock`. `ProviderSqlState` carries the SQLSTATE.
- Set `RedactProviderMessages = true` on the client to keep server text out of exceptions that end up in logs; the SQLSTATE and classification are kept. This covers `DbaQueryExecutionException` only; the provider exceptions that streams throw are not changed.

PostgreSQL notices, such as `RAISE NOTICE` output, are raised through `ProviderMessageReceived` on connections the client opens:

```csharp
pg.ProviderMessageReceived += (_, e) => Console.WriteLine(e.Message);
```

The streaming APIs (`QueryStreamAsync` and its typed variant) throw Npgsql's own exception, such as `PostgresException`, instead of `DbaQueryExecutionException`, and report cancellation as `OperationCanceledException`.

## Transactions

```csharp
await pg.RunInTransactionAsync(connectionString, async (client, token) =>
{
    await client.ExecuteNonQueryAsync(connectionString,
        "UPDATE public.accounts SET balance = balance - 10 WHERE id = 1",
        useTransaction: true, cancellationToken: token);
    await client.ExecuteNonQueryAsync(connectionString,
        "UPDATE public.accounts SET balance = balance + 10 WHERE id = 2",
        useTransaction: true, cancellationToken: token);
});
```

`RunInTransaction` and `RunInTransactionAsync` commit when the delegate returns and roll back when it throws. The default isolation level is `ReadCommitted`. For manual control use `BeginTransactionAsync`, `CommitAsync` and `RollbackAsync`. A client holds one transaction at a time; commands join it with `useTransaction: true` and the same connection details, and a different connection string throws `DbaTransactionException`.

## Bulk insert

```csharp
await pg.BulkInsertAsync(connectionString, table, "public.users_import", batchSize: 5000);
```

`BulkInsert` and `BulkInsertAsync` write a `DataTable` with PostgreSQL binary `COPY`. Columns are matched by the `DataTable` column names. `bulkCopyTimeout` is in seconds, and `0` means no timeout. Pass `useTransaction: true` to write inside the client's transaction.

## Copy tables

`PostgreSqlTableCopyAdapter` is the PostgreSQL source and destination for the provider-neutral `DbaTableCopyEngine`, which copies in keyset pages and can verify content and commit checkpoints with each page. Checkpoints are stored in `DbaClientX_TableCopyCheckpoints` in the current schema, and `ReadConsistency = DbaTableCopyReadConsistency.Snapshot` reads the source in one repeatable-read transaction.

PostgreSQL-native values such as arrays, ranges, `inet` prefixes and intervals stay lossless when the destination is also PostgreSQL. Copies to other providers reject them before writing unless the column is excluded or converted to `String`. A `numeric` declaration that can exceed `System.Decimal`, and enum or enum-array columns, are rejected before anything is written; cast or omit them in a source view.

## Read metadata

`GetDatabases`, `GetTables`, `GetColumns`, `GetIndexes`, `GetForeignKeys` and `GetRoutines` take a connection string and an optional schema or table filter, and return the same provider-neutral types as the other DbaClientX providers.

## Retry transient failures

Commands run once by default. With `CommandRetryMode = CommandRetryMode.ReplaySafe`, the client retries serialization failures (`40001`), deadlocks (`40P01`), lock-not-available (`55P03`), too many connections (`53300`) and object-in-use (`55006`), up to `MaxRetryAttempts` with exponential backoff from `RetryDelay`. Commands inside a transaction are never replayed. The [Core README](https://github.com/EvotecIT/DbaClientX/blob/master/DbaClientX.Core/README.md) describes the retry policy in full.

## Estimated query plans

`ExplainQueryPlan` and `ExplainQueryPlanAsync` capture one native PostgreSQL estimated plan without running the statement. Named `@name` or `:name` values are bound through Npgsql:

```csharp
using DBAClientX.QueryPlans;

var plan = await pg.ExplainQueryPlanAsync(
    connectionString,
    "SELECT id FROM public.users WHERE id = @id",
    new Dictionary<string, object?> { ["id"] = 42 },
    cancellationToken: cancellationToken);

foreach (var step in plan.Steps)
{
    Console.WriteLine($"{step.Detail}: {step.Schema}.{step.Table}, output={step.Estimates?.OutputRows}");
}
```

- Capture runs `EXPLAIN (ANALYZE FALSE, VERBOSE TRUE, COSTS TRUE, FORMAT JSON)` on a separate, unpooled connection in a read-only transaction. It leaves the client's own transaction alone, never replays the command, honors `CommandTimeout` and cancellation, and rolls back after a failure.
- It accepts one `SELECT`, `WITH`, `INSERT`, `UPDATE`, `DELETE` or `MERGE` statement of up to 1,048,576 characters. Positional `$1` parameters and scripts are rejected. It requires `standard_conforming_strings=on`.
- Planning can still take locks and call planner-time functions; the read-only transaction prevents local writes but does not sandbox external effects of custom functions. Bound values record the parameter context; they do not force a particular plan-cache behavior.

`PostgreSqlQueryPlanParser.Parse(sql, explainJson)` imports the same estimated JSON offline. Operator IDs are assigned in preorder with root parent `-1`, `Plan Rows` maps to output rows and `Total Cost` to subtree cost; rows read and table cardinality stay unknown, and parallel estimates are not multiplied. The parser rejects actual execution counters, duplicate properties and multi-statement documents, and is limited to 16,777,216 characters, 128 nesting levels and 4096 operators. `ScanOperations` reports access methods; `FullScans` and `QueryPlanAssert` are SQLite-only and reject PostgreSQL plans.

## See also

- [.NET guide](https://github.com/EvotecIT/DbaClientX/blob/master/docs/dotnet-guide.md): querying, streaming, the query builder and paging
- [Verified and resumable table copies](https://github.com/EvotecIT/DbaClientX/blob/master/docs/table-copy.md)
- [Data movement](https://github.com/EvotecIT/DbaClientX/blob/master/docs/data-movement.md)
- [DBAClientX.Core](https://github.com/EvotecIT/DbaClientX/blob/master/DbaClientX.Core/README.md): mapping, errors, retries and diagnostics
- [DbaClientX repository](https://github.com/EvotecIT/DbaClientX)
