# DBAClientX.Core

Shared building blocks for the DbaClientX database providers: the query builder and paging, record and parameter mapping, retries, execution diagnostics, the table-copy engine and the common error contract.

[![NuGet](https://img.shields.io/nuget/v/DBAClientX.Core)](https://www.nuget.org/packages/DBAClientX.Core) [![Downloads](https://img.shields.io/nuget/dt/DBAClientX.Core)](https://www.nuget.org/packages/DBAClientX.Core)

Part of [DbaClientX](https://github.com/EvotecIT/DbaClientX). Every provider package (`DBAClientX.SqlServer`, `DBAClientX.PostgreSql`, `DBAClientX.MySql`, `DBAClientX.SQLite`, `DBAClientX.Oracle`, `DbaClientX.AzureTables`) depends on it and brings it in, so most applications install a provider instead of this package. Reference it directly when a library only builds queries, maps records or implements a table-copy adapter. It has no database driver dependency. Targets `net472` (built on Windows only), `net8.0` and `net10.0`.

## Install

```powershell
dotnet add package DBAClientX.Core
```

To run queries, add a provider as well, for example `dotnet add package DBAClientX.SqlServer`.

## Quick start

Build a query once, page it by key and run each page through a provider client:

```csharp
using System.Data;
using DBAClientX;
using DBAClientX.QueryBuilder;

var paging = new KeysetPagination(100, KeysetColumn.Asc<int>("Id"));
var source = new Query()
    .Select("Id", "Name")
    .From("dbo.Users")
    .Where("IsActive", true);

string? cursor = null; // Pass the previous page's NextCursor to continue.
var (sql, parameters) = paging.CreatePageQuery(source, cursor).CompileWithNamedParameters(SqlDialect.SqlServer);

using var sqlServer = new SqlServer { ReturnType = ReturnType.DataTable };
var connectionString = SqlServer.BuildConnectionString("sql01", "App", integratedSecurity: true, ssl: true);
var table = (DataTable)(await sqlServer.QueryAsync(connectionString, sql, parameters))!;

var page = paging.CreatePage(table);
foreach (DataRow row in page.Items)
{
    Console.WriteLine(row["Name"]);
}
cursor = page.NextCursor; // null on the last page
```

`SqlServer` comes from `DBAClientX.SqlServer`; the query, dialect and paging types come from this package.

## Build queries

Identifier methods quote every identifier, and dots separate schema parts (`dbo.Users` becomes `[dbo].[Users]` on SQL Server). Values become parameters when compiled with `CompileWithParameters` (positional) or `CompileWithNamedParameters` (`@p0`, or `:p0` on Oracle). `SqlDialect` selects `SqlServer`, `PostgreSql`, `MySql`, `SQLite` or `Oracle`.

```csharp
var aggregate = new Query()
    .Select("DepartmentId")
    .SelectRaw("COUNT(*)")
    .From("Employees")
    .GroupBy("DepartmentId")
    .HavingRaw("COUNT(*)", ">", 5)
    .OrderByRaw("COUNT(*) DESC");

var joined = new Query()
    .Select("u.Id", "o.Total")
    .From("Users", "u")
    .Join("Orders", "o", "u.Id", "=", "o.UserId");

var (sql, parameters) = joined.CompileWithParameters(SqlDialect.PostgreSql);
```

- `SelectRaw`, `FromRaw`, `JoinRaw`, `WhereRaw`, `WhereContainsRaw`, `GroupByRaw`, `HavingRaw` and `OrderByRaw` emit caller-written SQL. Never pass user input to them. The two-string join overloads are obsolete because they treat both arguments as raw SQL.
- `SqlIdentifier.Quote(dialect, name)` quotes a mapped or user-supplied name for use in such a fragment. `DbaIdentifierPath` splits and unquotes multipart names the same way bulk operations and table copies do.
- `WhereNot(q => ...)` negates a group of conditions. `WhereContains(column, text, folding)` matches text anywhere in a column with every pattern character escaped (`TextFolding.None`, `Database`, or `Invariant` for .NET Unicode folding on SQLite with `SQLiteUnicodeText` registered).
- Comparison operators are limited to a safe set, and negative `Limit`, `Offset` and `Top` values are rejected.

Compound queries keep their scope: `OrderBy`, `Limit`, `Top` and `Offset` on the root query apply to the combined result, while clauses on a `Union`, `UnionAll` or `Intersect` operand stay inside that operand. Mixed operators compose left to right and nested operands keep their grouping. Order the combined result by its output column names. SQL Server requires a locally ordered operand to have a limit or offset.

```csharp
var recent = new Query().Select("Id").From("CurrentRuns")
    .Union(new Query().Select("Id").From("ArchivedRuns"))
    .OrderByDescending("Id")
    .Limit(20).Offset(40);
var (sql, parameters) = recent.CompileWithNamedParameters(SqlDialect.SQLite);
```

An offset without a limit returns every remaining row: SQLite and MySQL get the dialect's unlimited-limit form, PostgreSQL, SQL Server and Oracle use standalone offset syntax. A zero limit returns no rows.

Generated subqueries give explicit projections unique internal names on SQL Server and MySQL, so duplicate result names survive by position. Unnamed expressions get stable names such as `dbx_column_0` when a name is required; use `SelectRaw("COUNT(*) AS Total")` to choose one. For joins that expose duplicate names through `*`, select the columns explicitly. MySQL wrappers that need renaming use CTEs, which require MySQL 8 or MariaDB 10.2 and later.

## Page results

`KeysetPagination` pages by key values (seek paging), so a late page costs the same as the first when an index covers the keys. `OffsetPagination` can jump to any page but reads every earlier row. Both return a copy of the source query with the dialect's `TOP`/`LIMIT`/`FETCH`, fetch one extra row to detect the next page, and return an opaque, URL-safe cursor.

- Keyset columns must be non-null and unique together; end with the primary key. The source query must not set `ORDER BY`, `Limit`, `Offset`, `Top` or `UNION`. Offset paging needs `ORDER BY` on a unique column set.
- Keyset page queries must be compiled with parameters. `Compile()` throws, because literal SQL loses precision such as fractional seconds.
- Cursors are unsigned by default, so treat them as untrusted input. Declare key types (`KeysetColumn.Asc<long>("Id")`) to reject values of another type, and set `SigningKey` (random bytes kept on the server) to reject modified cursors. Signing does not authorize access, so keep applying the caller's filters.
- SQL Server sends `DateTime` parameters as `datetime`. For `datetime2` keys set `UseDateTime2ForDateTimeParameters = true` on the `SqlServer` client so page boundaries do not repeat or skip rows.

On `net8.0` and later, `StreamAsync` reads a whole result page by page with bounded memory, and `ReadPagesAsync` yields each page with its cursor so a consumer can stop and resume:

```csharp
using DBAClientX.Mapping;

await foreach (var user in paging.StreamAsync(
    source,
    SqlDialect.SqlServer,
    (sql, parameters, ct) => sqlServer.QueryStreamAsync(connectionString, sql, DbaRecordMapper.For<UserRow>(), parameters, cancellationToken: ct),
    user => new object?[] { user.Id }))
{
    // Memory stays bounded by the page size.
}

public sealed class UserRow
{
    public int Id { get; set; }
    public string Name { get; set; } = "";
}
```

Automatic keyset streaming checks that every row advances. Numeric, boolean and temporal keys use their natural order. Text, GUID, binary, mixed numeric storage and floating-point keys with `NaN` need `CompareKeys`, a comparison of complete key tuples in the database's own order.

`SqlValueRank.Ordinal(column, tokens)` declares an explicit category order shared by `SelectValueRank`, `OrderByValueRank` and `KeysetColumn.ValueRank`. It compiles only for `SqlDialect.SQLite` and only with parameters.

## Map records

`DbaRecordMapper` maps rows to objects for the providers' typed `QueryStreamAsync<T>`, `QueryAsListAsync<T>` and similar calls:

- `DbaRecordMapper.For<T>()` maps columns to properties by name, case-insensitively, converting text dates, enums and GUIDs.
- `DbaRecordMapper.Bind<T>(schema)` resolves column ordinals once for a known layout. Bind again after `NextResult()` or any layout change.
- `DbaRecordMapper.Values()` returns each row as `object?[]`, with `DBNull` replaced by `null`.

Mappers must copy what they need, because the record is reused for the next row. On `net8.0` and later, `ChunkAsync(size)` groups any `IAsyncEnumerable<T>` into lists for batched writes.

## Map parameters

`DbInvoker` runs a statement or stored procedure once per item, mapping item properties to parameters. The provider package must be referenced so its executor can be found:

```csharp
using DBAClientX.Invoker;
using DBAClientX.Mapping;

var items = new[] { new { Id = 1, Name = "Alice" } };
var map = new Dictionary<string, string> { ["Id"] = "@Id", ["Name"] = "@Name" };

int affected = await DbInvoker.ExecuteSqlAsync(
    providerAlias: "sqlserver",
    connectionString: connectionString,
    sql: "INSERT INTO dbo.Users (Id, Name) VALUES (@Id, @Name)",
    items: items,
    map: map,
    options: new DbParameterMapperOptions { DateTimeOffsetAsUtcDateTime = true });
```

- Provider aliases are `sqlserver`/`mssql`, `postgresql`/`postgres`/`pgsql`, `mysql`, `sqlite` and `oracle`. `DbaConnectionFactory.SupportedProviders` lists them and `DbaConnectionFactory.TryGetProvider` normalizes user input.
- Map keys can be dotted paths (`User.Name`) or names from the `ambient` dictionary, such as a run id.
- Input is enumerated lazily when no batch size is set. `DbExecutionOptions.ParallelDegree` runs a fixed worker set, capped at `DbExecutionOptions.MaximumParallelDegree`.

Use `DbaParameterValue` in a parameter dictionary when a command needs an explicit ADO.NET type or size, for example `new DbaParameterValue(null, DbType.String, 4000)` for a nullable Unicode input with a stable size. A separate parameter-type dictionary takes precedence over the descriptor's type. Size `-1` requests an unbounded value where the provider supports it.

## Read errors

The provider clients share one error contract:

- A failed query, scalar or non-query call throws `DBAClientX.DbaQueryExecutionException`. `ProviderMessages` holds what the server reported (number, severity, state, line and text, plus detail, hint and position on PostgreSQL), and `ProviderErrorKind` classifies the failure the same way on every provider, for example `MissingTable`, `UniqueViolation`, `Deadlock`, `Timeout` or `PermissionDenied`.
- Server messages can name objects and include data values. Set `RedactProviderMessages = true` on the client to keep them out of exceptions; the error code, SQLSTATE and classification are kept. This covers `DbaQueryExecutionException` only; the provider exceptions that streams throw are not changed.
- `ProviderMessageReceived` raises informational messages while a command runs. SQL Server (`PRINT`, low-severity `RAISERROR`) and PostgreSQL (notices) raise it.
- The streaming APIs (`QueryStreamAsync` and its typed and read-only variants) throw the provider's own exception, for example `SqlException` or `SqliteException`, and report cancellation as `OperationCanceledException`.
- `QueryReaderAsync` on each relational provider returns an owned `DbaDataReader`. Disposing it closes the provider reader, the command and any connection DbaClientX opened.

## Retry transient failures

Provider clients share the `TransientRetry` engine. `MaxRetryAttempts` includes the first attempt and `RetryDelay` is the exponential-backoff base. Opening the connection is retried separately from running the command.

Commands run once by default (`CommandRetryMode.Never`), including queries, scalars, mapped results and reader startup. Returning rows does not make a command read-only: a batch, stored procedure or `INSERT ... RETURNING` can commit a write before a later statement fails. Opt in on a dedicated client only when all of its SQL and mapping callbacks are safe to repeat:

```csharp
using var reads = new DBAClientX.SQLite
{
    CommandRetryMode = CommandRetryMode.ReplaySafe,
    MaxRetryAttempts = 3,
    RetryDelay = TimeSpan.FromMilliseconds(100)
};
var total = await reads.ExecuteScalarAsync("app.db", "SELECT COUNT(*) FROM Users");
```

`RetryNonQueryOperations` is a non-query-only opt-in. Neither replays a command inside an explicit, ambient or library-owned transaction; roll back and decide whether the whole unit of work can be repeated. Streaming never replays rows after enumeration starts.

## Trace and measure execution

`DBAClientX.Diagnostics.DbaClientXDiagnostics` exposes an `ActivitySource` and a `Meter`, both named `DbaClientX`. Subscribe with `ActivityListener`, `MeterListener` or an OpenTelemetry collector. Without a listener, execution allocates no per-command telemetry state.

Activities are `DbaClientX.Command` and `DbaClientX.Connection.Open`, with the provider, operation, outcome, retry count and known row count. The statement fingerprint is the SHA-256 of the exact SQL text, the same value as `DbaQueryExecutionException.QueryFingerprint`. SQL text, parameter values, connection strings and exception messages are never recorded.

| Instrument | Unit | Meaning |
| --- | --- | --- |
| `dbaclientx.command.duration` | seconds | Logical execution, including retry delays and library-owned result consumption |
| `dbaclientx.command.count` | commands | One measurement per logical execution |
| `dbaclientx.command.retries` | retries | Retries within that execution |
| `dbaclientx.command.rows` | rows | Rows materialized, mapped or emitted, or affected rows the provider reported |
| `dbaclientx.connection.open.duration` | seconds | One native connection-open attempt, including pool wait |

Metric dimensions are `db.system.name` (`mssql`, `postgresql`, `mysql`, `oracle`, `sqlite` or `other`), `dbaclientx.operation` and `dbaclientx.outcome` (`success`, `error`, `canceled` or `abandoned`). A stream disposed early reports `abandoned`. Subscriber failures never replace database results or errors.

```csharp
using System.Diagnostics.Metrics;
using DBAClientX.Diagnostics;

using var listener = new MeterListener
{
    InstrumentPublished = (instrument, owner) =>
    {
        if (instrument.Meter.Name == DbaClientXDiagnostics.MeterName &&
            instrument.Name == "dbaclientx.command.duration")
            owner.EnableMeasurementEvents(instrument);
    }
};
listener.SetMeasurementEventCallback<double>((instrument, seconds, tags, state) =>
    Console.WriteLine($"Command duration: {seconds:F6}s"));
listener.Start();
```

For a caller-owned `DbConnection`, `DbaClientXDiagnostics.OpenConnection` and `OpenConnectionAsync` record the open without taking ownership or retrying.

## Copy tables

`DbaTableCopyEngine` copies tables between any two adapters that implement `IDbaTableCopySource` and `IDbaTableCopyDestination`. The provider packages supply them, for example `SqlServerTableCopyAdapter`, `PostgreSqlTableCopyAdapter` and `DbaAzureTablesAdapter`.

```csharp
using DBAClientX.DataMovement;

var result = await new DbaTableCopyEngine().CopyAsync(
    sourceAdapter,
    destinationAdapter,
    new[] { new DbaTableCopyDefinition("SourceRows", "dbo.ArchiveRows", new[] { "Id" }) { UseKeysetPagination = true } },
    new DbaTableCopyOptions
    {
        VerifyContent = true,
        CollectPerformanceStatistics = true,
        Progress = progress => Console.WriteLine(
            $"{progress.TableName}: {progress.Phase}, {progress.RowsPerSecond:F0} rows/s, " +
            $"remaining {progress.EstimatedRemaining}")
    },
    cancellationToken);

foreach (var phase in result.Performance!.Phases)
{
    Console.WriteLine($"{phase.Phase}: {phase.Duration}, source rows read {phase.SourceRowsRead}");
}
```

- `VerifyRowCounts` is on by default. `VerifyContent` compares row counts and a SHA-256 checksum over the copied columns, and needs keyset pagination on every definition.
- `CheckpointId` and `Resume` commit each page together with a checkpoint in the destination database, so an interrupted copy can continue. `MaxPageBytes` bounds the estimated payload of a page.
- `ClearDestination` discards destination rows first and is off by default.
- `Progress` reports elapsed time, rows per second and the estimated time left in the current table and phase (omitted when the row count is unknown). On resume, `RowsCopied` includes rows already committed while `RowsProcessedThisPass` counts only this run.
- `CollectPerformanceStatistics` records per-phase durations, rows read and written and estimated payload bytes. Nested phases are excluded from their parent's duration, so phase times do not double count.

## Check query plans

`DBAClientX.QueryPlans` catches statements that read every row of a large table before they reach production. The providers return plans as `DbaQueryPlan` (for example `SQLite.ExplainQueryPlanAsync` and the SQL Server estimated plan API), and `QueryPlanAssert` checks them in any test framework:

```csharp
var plan = await sqlite.ExplainQueryPlanAsync("monitoring.db", sql, parameters);
QueryPlanAssert.NoFullScan(plan, "ProbeResults"); // throws QueryPlanViolationException with the SQL and plan
var check = QueryPlanAssert.Check(plan, new QueryPlanRules("ProbeResults"));
```

`QueryPlanRules`, `QueryPlanAssert.Check` and `NoFullScan` apply SQLite plan semantics; other providers' plans carry `Provenance` and are rejected by those rules. `SqlSargabilityAnalyzer.Analyze(sql)` is a text heuristic that reports functions wrapped around columns in `WHERE`/`ON`, a `COLLATE` applied to a compared column and leading-wildcard `LIKE` patterns; confirm its findings with the plan. `SqlStatementText.Split(script)` splits a script into statements. Plans depend on data and statistics, so check them against a database shaped like production.

## See also

- [.NET guide](https://github.com/EvotecIT/DbaClientX/blob/master/docs/dotnet-guide.md): queries, streaming, bulk inserts, connection strings, the query builder and paging
- [Declared category order on SQLite](https://github.com/EvotecIT/DbaClientX/blob/master/docs/dotnet-guide.md#declared-category-order-on-sqlite)
- [Verified and resumable table copies](https://github.com/EvotecIT/DbaClientX/blob/master/docs/table-copy.md)
- [Data movement](https://github.com/EvotecIT/DbaClientX/blob/master/docs/data-movement.md)
- [Architecture boundaries](https://github.com/EvotecIT/DbaClientX/blob/master/docs/architecture-boundaries.md)
- [DbaClientX on GitHub](https://github.com/EvotecIT/DbaClientX)
