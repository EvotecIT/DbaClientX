# DBAClientX.Oracle

Oracle Database client for .NET: queries, typed streaming, bulk inserts, transactions, checkpointed table copies and estimated plans, built on Oracle's managed ODP.NET driver.

[![NuGet](https://img.shields.io/nuget/v/DBAClientX.Oracle)](https://www.nuget.org/packages/DBAClientX.Oracle) [![Downloads](https://img.shields.io/nuget/dt/DBAClientX.Oracle)](https://www.nuget.org/packages/DBAClientX.Oracle)

Part of the DbaClientX family. It depends on `DBAClientX.Core` and on `Oracle.ManagedDataAccess.Core` (`net8.0`, `net10.0`) or `Oracle.ManagedDataAccess` (`net472`), and targets `net472`, `net8.0` and `net10.0` (`net472` builds only on Windows). Source and issues: https://github.com/EvotecIT/DbaClientX

## Install

```bash
dotnet add package DBAClientX.Oracle
```

## Quick start

```csharp
using DBAClientX.Mapping;

using var oracle = new DBAClientX.Oracle();
var connectionString = DBAClientX.Oracle.BuildConnectionString(
    "ora01", "APPPDB", "app_reader", Environment.GetEnvironmentVariable("APP_DB_PASSWORD") ?? "");

var users = await oracle.QueryAsListAsync(
    connectionString,
    "SELECT id, name FROM users WHERE active = :active ORDER BY id",
    DbaRecordMapper.For<UserRow>(),
    new Dictionary<string, object?> { ["active"] = 1 });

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

Write the type as `DBAClientX.Oracle`: a plain `Oracle` resolves to the driver's `Oracle` namespace. `DbaRecordMapper.For<T>()` matches columns to properties by name, ignoring case, so Oracle's uppercase `ID` and `NAME` map to `Id` and `Name`, and `NUMBER` values are converted to the property type.

## Connect

Most methods have two overloads: one that takes `host`, `serviceName`, `username` and `password`, and one that takes a full ODP.NET connection string.

- `DBAClientX.Oracle.BuildConnectionString(host, serviceName, username, password, port)` builds an Easy Connect `Data Source` (`host[:port]/service`) with pooling enabled.
- Connection strings need a `Data Source` and a `User Id`. Use `User Id=/` for external (OS or wallet) authentication; it cannot be combined with proxy authentication.
- `Ping` and `PingAsync` run `SELECT 1 FROM dual` and return `false` instead of throwing.

Commands bind parameters by name, so `:name` placeholders can appear in any order.

## Run commands

```csharp
using System.Data;
using DBAClientX;

using var oracle = new DBAClientX.Oracle { ReturnType = ReturnType.DataTable };

var table = (DataTable?)await oracle.QueryAsync(connectionString, "SELECT id, name FROM users");
var count = await oracle.ExecuteScalarAsync(connectionString, "SELECT COUNT(*) FROM users");
await oracle.ExecuteNonQueryAsync(
    connectionString,
    "UPDATE users SET last_login = SYSTIMESTAMP WHERE id = :id",
    new Dictionary<string, object?> { ["id"] = 42 });
```

`Query`/`QueryAsync` return a `DataSet` unless `ReturnType` says otherwise (`DataTable`, `DataRow`, `PSObject` or `SingleValue`). Every command has a synchronous counterpart (`Query`, `ExecuteScalar`, `ExecuteNonQuery`). Pass `parameterTypes` with `OracleDbType` values when a value needs an explicit type, for example a typed null.

## Stream rows

The streaming APIs are available on `net8.0` and `net10.0`.

```csharp
await foreach (var user in oracle.QueryStreamAsync(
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
var result = await oracle.ExecuteStoredProcedureAsync(
    connectionString,
    "APP.GET_RECENT_USERS",
    new Dictionary<string, object?> { ["p_limit"] = 100 });
```

The command runs with `CommandType.StoredProcedure`, and every result set is read into the configured `ReturnType`. Pass `parameterDirections` for `Output` or `InputOutput` parameters; their values are written back into the parameters dictionary after the call.

## Read errors

A failed query, scalar or non-query call throws `DBAClientX.DbaQueryExecutionException`:

- `ProviderMessages` holds one entry per error the server reported, each starting with its `ORA-nnnnn` code.
- `ProviderErrorKind` classifies the failure the same way on every provider. Oracle adds connection-specific kinds such as `ConnectionIdentifierUnresolved` (ORA-12154), `ServiceNotRegistered` (ORA-12514) and `ListenerUnavailable` (ORA-12541). `ProviderErrorCode` carries the ORA number.
- Set `RedactProviderMessages = true` on the client to keep server text out of exceptions that end up in logs; the error code and classification are kept. This covers `DbaQueryExecutionException` only; the provider exceptions that streams throw are not changed.

The Oracle client does not raise `ProviderMessageReceived`. The streaming APIs (`QueryStreamAsync` and its typed variant) throw the driver's own exception, such as `OracleException`, instead of `DbaQueryExecutionException`, and report cancellation as `OperationCanceledException`.

## Transactions

```csharp
await oracle.RunInTransactionAsync(connectionString, async (client, token) =>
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
await oracle.BulkInsertAsync(connectionString, table, "APP.USERS_IMPORT", batchSize: 5000);
```

`BulkInsert` and `BulkInsertAsync` write a `DataTable` with `OracleBulkCopy`. Columns are matched by the `DataTable` column names, which follow Oracle's name folding unless they are written in double quotes (`"Id"`). `bulkCopyTimeout` is in seconds, and the default is no timeout. The async method opens the connection asynchronously and checks cancellation before each batch; the driver cannot cancel a batch that is already being written.

## Copy tables

`OracleTableCopyAdapter` is the Oracle source and destination for the provider-neutral `DbaTableCopyEngine`, which copies in keyset pages and can verify content and commit checkpoints with each page.

- The adapter keeps the exact case and punctuation of source result columns. Use delimited key names, such as `new[] { "\"Id\"" }`, for mixed-case columns; ordinary unquoted snake-case keys follow Oracle's uppercase folding.
- For checkpointed copies, create destination tables with `SEGMENT CREATION IMMEDIATE` or allocate their storage first: Oracle's serializable checkpoint writes need existing storage, and preflight rejects deferred destinations before writing rows. Static partitioned tables need storage for every leaf partition or subpartition. Interval and automatic list partitioning, including automatic subpartitions, are not supported as checkpoint destinations, because native partition creation cannot be rolled back with a probe's rows.
- The adapter creates its own `DbaX_TableCopyCheckpoints` table with immediate storage. It does not allocate storage for user tables or retry failed pages. Transactional string writes keep `NCHAR` and `NVARCHAR2` national-character bindings.
- Cancellation keeps the committed pages. Set `Resume = true` with the same checkpoint identifier to continue; the engine verifies the committed prefix first. `ReadConsistency = DbaTableCopyReadConsistency.Snapshot` reads the source in one serializable transaction.
- `NUMBER` and `FLOAT` values beyond `System.Decimal` precision are carried losslessly to compatible destinations. Source checks resolve local and public synonyms and reject database-link synonyms; BC `DATE` values fail before paging unless the column is excluded or converted.

## Read metadata

`GetDatabases`, `GetTables`, `GetColumns`, `GetIndexes`, `GetForeignKeys` and `GetRoutines` take a connection string and an optional schema (owner) or table filter, and return the same provider-neutral types as the other DbaClientX providers.

## Retry transient failures

Commands run once by default. With `CommandRetryMode = CommandRetryMode.ReplaySafe`, the client retries ORA-12541 (no listener), ORA-12545 (host unreachable), ORA-01089 (immediate shutdown in progress), ORA-03113 and ORA-03114 (lost connection), up to `MaxRetryAttempts` with exponential backoff from `RetryDelay`. Commands inside a transaction are never replayed. The [Core README](https://github.com/EvotecIT/DbaClientX/blob/master/DbaClientX.Core/README.md) describes the retry policy in full.

## Estimated query plans

`ExplainQueryPlan` and `ExplainQueryPlanAsync` capture the plan for one `SELECT` or `WITH` statement without running it. The connection must use TCPS: an explicit `tcps://` Easy Connect data source, or a descriptor whose addresses all use `PROTOCOL=TCPS`, with the wallet or trust settings the server requires. Capture enforces server DN matching; unresolved TNS aliases and plaintext fallback addresses are rejected.

```csharp
using DBAClientX.QueryPlans;
using Oracle.ManagedDataAccess.Client;

var plan = await oracle.ExplainQueryPlanAsync(
    tcpsConnectionString,
    "SELECT e.id FROM events e WHERE e.id = :id",
    new Dictionary<string, object?> { ["id"] = 42 },
    new Dictionary<string, OracleDbType> { ["id"] = OracleDbType.Int32 },
    cancellationToken);

foreach (var step in plan.Steps)
{
    Console.WriteLine($"{step.Id} <- {step.ParentId}: {step.Detail}; output={step.Estimates?.OutputRows}");
}
```

- Capture opens its own unpooled, non-enlisted connection and writes to Oracle's built-in `SYS.PLAN_TABLE$` only after checking that it is a temporary table. It creates and drops no tables, leaves the client's transaction alone, never replays the command and rolls back its own rows before returning.
- It needs `CREATE SESSION`, access to the explained objects and Oracle's standard grants on the temporary plan table. Writes, scripts, local PL/SQL functions and quoted or positional bind names are rejected. Bind names start with a letter and may contain letters, digits, `_`, `$` and `#`.
- `CommandTimeout`, or the connection's command timeout, controls capture. Rollback has its own five-second deadline, and a cleanup failure or a cancellation during cleanup prevents the plan from being returned. Parsing and optimization can take metadata locks or call optimizer functions, and their external effects cannot be rolled back.
- An estimated plan can differ from a cached execution plan, particularly with bind variables, and some implicit date-bind conversions are not supported. See [Oracle's execution-plan documentation](https://docs.oracle.com/en/database/oracle/oracle-database/19/tgsql/generating-and-displaying-execution-plans.html).

`OracleQueryPlanParser.Parse(sql, planRows)` imports plan rows offline from a `DataTable` with `ID`, `PARENT_ID` and `OPERATION`, and optionally `PLAN_ID`, `OPTIONS`, `OBJECT_OWNER`, `OBJECT_NAME`, `OBJECT_TYPE`, `OBJECT_ALIAS`, `CARDINALITY` and `COST`. Numeric columns must hold CLR numeric values; convert provider-specific types first. The parser keeps operator and parent IDs, physical names, alias text and the cardinality and cost estimates, and does not treat index names as table names. Rows read, table cardinality and database stay unknown. Import and capture reject mixed plans, duplicate IDs, missing parents, cycles, more than 128 levels or 4096 operators, and text fields over 4096 characters; captured SQL is limited to 1,048,576 characters. `FullScans` and `QueryPlanAssert` are SQLite-only and reject Oracle plans.

## See also

- [.NET guide](https://github.com/EvotecIT/DbaClientX/blob/master/docs/dotnet-guide.md): querying, streaming, the query builder and paging
- [Verified and resumable table copies](https://github.com/EvotecIT/DbaClientX/blob/master/docs/table-copy.md)
- [Data movement](https://github.com/EvotecIT/DbaClientX/blob/master/docs/data-movement.md)
- [DBAClientX.Core](https://github.com/EvotecIT/DbaClientX/blob/master/DbaClientX.Core/README.md): mapping, errors, retries and diagnostics
- [DbaClientX repository](https://github.com/EvotecIT/DbaClientX)
