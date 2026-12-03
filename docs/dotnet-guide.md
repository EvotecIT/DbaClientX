# DbaClientX .NET guide

Querying, streaming, bulk writes, connection strings, the query builder and paging from C#. Each provider package also has its own README with provider-specific examples.

## Query Data

```csharp
using DBAClientX;
using System.Data;

using var sqlServer = new SqlServer {
    ReturnType = ReturnType.DataTable
};

var result = await sqlServer.QueryAsync(
    "SQL1",
    "master",
    integratedSecurity: true,
    query: "SELECT TOP 1 * FROM sys.databases");

if (result is DataTable table) {
    foreach (DataRow row in table.Rows) {
        Console.WriteLine(row["name"]);
    }
}
```

## Handle Query Errors

A failed command throws `DbaQueryExecutionException`. `ProviderMessages` holds what the server reported: number, severity, state, line and text, plus detail, hint and position on PostgreSQL. `ProviderErrorKind` classifies the failure the same way across providers. The streaming APIs (`QueryStreamAsync` and its typed and read-only variants) throw the provider's own exception instead, for example `SqlException` or `SqliteException`, and report cancellation as `OperationCanceledException`. `RedactProviderMessages` applies only to `DbaQueryExecutionException`; it does not change those provider exceptions, so keep them out of shared logs yourself. Set `RedactProviderMessages = true` on the client to leave server messages out of exceptions that are logged. Subscribe to `ProviderMessageReceived` for informational messages such as SQL Server `PRINT` output.

## Stream Typed Rows

`Query`/`QueryAsync` build a whole `DataTable` in memory. For large results, stream instead and pick the lightest shape that fits:

| API | Memory | Use when |
| --- | --- | --- |
| `Query`, `QueryAsync` (`DataTable`/`DataSet`) | Whole result | Small results, PowerShell output, code that needs a `DataTable` |
| `QueryStreamAsync` (`DataRow`) | One row plus a detached `DataRow` per row | Existing `DataRow` code; SQLite may switch to a wider row schema mid-stream |
| `QueryStreamAsync<T>(…, map)` | One row | Large results, typed consumers, reports and exports |
| `QueryStreamAsync<T>(…).ChunkAsync(n)` | One chunk | Batched writes: bulk inserts, dataset chunks, HTTP responses |
| `QueryReaderAsync` (`DbaDataReader`) | One row | Full reader control, for example `SqlBulkCopy` from a reader |

```csharp
using DBAClientX;
using DBAClientX.Mapping;

using var sqlite = new DBAClientX.SQLite();

// Map columns to properties by name (case-insensitive), converting SQLite text dates, enums and GUIDs.
await foreach (var evt in sqlite.QueryStreamAsync("monitoring.db", "SELECT Id, Zone, CreatedUtc FROM Events", DbaRecordMapper.For<EventRow>())) {
    Console.WriteLine($"{evt.Id} {evt.Zone}");
}

// Hand-written maps are fastest; chunk them for batch consumers.
await foreach (var chunk in sqlite.QueryStreamAsync("monitoring.db", "SELECT Id, Zone FROM Events", r => (r.GetInt64(0), r.GetString(1))).ChunkAsync(5_000)) {
    await WriteBatchAsync(chunk);
}
```

`DbaRecordMapper.Values()` maps each row to an `object?[]`, with `DBNull` replaced by `null`, for columnar consumers. Mappers must copy what they need, because the record is reused for the next row. The typed streams are available on .NET Standard 2.1, .NET 8 and later for SQL Server, PostgreSQL, MySQL, Oracle and SQLite; SQLite also has `QueryReadOnlyStreamAsync<T>` for a read-only stream of a database file and `QueryStreamWithConnectionStringAsync<T>` for other connection options. Canceling a SQLite stream interrupts the statement that is running when the stream opened its own connection and the SQL contains no `BEGIN` or `SAVEPOINT` statement. Inside the client's transaction, or for a batch that starts one, cancellation takes effect between rows instead, so it cannot stop a long statement.

`DbaRecordMapper.Bind<T>(schema)` resolves column ordinals once per result. It uses the same conversions and null handling as `For<T>()`, without checking every column name on every row. Bind before reading values, and bind again after `NextResult()` or any change to the column layout. The delegate retains column metadata and can be reused with independent readers that have that same layout. Use `For<T>()` when one delegate must automatically adapt to different layouts.

```csharp
Func<System.Data.IDataRecord, EventRow>? map = null;
var events = await sqlite.QueryAsListAsync(
    "monitoring.db", "SELECT Id, Zone, CreatedUtc FROM Events",
    row => map!(row),
    initialize: schema => map = DbaRecordMapper.Bind<EventRow>(schema));
```

## Bulk Insert

```csharp
using System.Data;
using DBAClientX;

using var sqlServer = new SqlServer();
var table = new DataTable();
table.Columns.Add("Id", typeof(int));
table.Columns.Add("Name", typeof(string));
table.Rows.Add(1, "Example");

sqlServer.BulkInsert(
    serverOrInstance: "SQL1",
    database: "App",
    integratedSecurity: true,
    table: table,
    destinationTable: "dbo.ImportUsers",
    options: new SqlServerBulkInsertOptions
    {
        AutoCreateTable = true,
        BulkCopyOptions = Microsoft.Data.SqlClient.SqlBulkCopyOptions.TableLock
    },
    batchSize: 1000,
    bulkCopyTimeout: 60);
```

## Build Connection Strings

```csharp
var sqlServer = DBAClientX.SqlServer.BuildConnectionString("SQL1", "App", integratedSecurity: true, ssl: true);
var postgres = DBAClientX.PostgreSql.BuildConnectionString("localhost", "app", "user", "password", ssl: true);
var mysql = DBAClientX.MySql.BuildConnectionString("localhost", "app", "user", "password", ssl: true);
var sqlite = DBAClientX.SQLite.BuildConnectionString("app.db");
```

SQLite accepts ordinary filenames and `file:` URIs. Long Windows filenames use extended paths and the locking-capable `win32-longpath` VFS unless the caller selects a VFS. File URI authorities must be empty or exactly `localhost`; pass Windows network shares as ordinary UNC filenames. Explicit connection options take precedence over URI hints, and native options such as `immutable=1` are retained. Shared-memory URI targets stay in memory. Table-copy and backup guards resolve file and directory links, including aliases in parent directories, before changing a destination.

## Stream database rows into OfficeIMO.Data.Arrow

Each relational provider exposes `QueryReaderAsync`, which returns an owned, forward-only `DbaDataReader`. Disposing it closes the provider reader, command, and any connection DbaClientX opened. Provider failures raised later by synchronous or asynchronous row navigation and field access are normalized to the same sanitized exception and caller-cancellation contract used while opening the reader. This is the integration boundary for bounded consumers; DbaClientX provider packages intentionally do not depend on Apache.Arrow.

```csharp
using DBAClientX;
using OfficeIMO.Data.Arrow;

var client = new PostgreSql();
await using var reader = await client.QueryReaderAsync(
    connectionString,
    "select id, payload from public.events order by id",
    cancellationToken: cancellationToken);

await foreach (var batch in reader.ReadArrowBatchesAsync(
    new ArrowReadOptions { BatchSize = 16_384 },
    cancellationToken))
{
    using (batch)
    {
        // Consume one bounded Apache Arrow RecordBatch.
    }
}
```

OfficeIMO.Data.Arrow also provides `OpenArrowStream` and `ExportArrowCStream`. Keep the returned stream owner alive until its managed or native consumer has finished, and dispose the `DbaDataReader` last. SQL Server, PostgreSQL, MySQL, Oracle, and SQLite expose the same owned async-reader shape.

## Query Builder

```csharp
using DBAClientX.QueryBuilder;

var query = new Query()
    .Select("*")
    .From("users")
    .Where("name", "Alice")
    .Where("age", ">", 30);

var (sql, parameters) = QueryBuilder.CompileWithParameters(query);
```

Identifier methods always quote identifiers. Use explicit raw methods for trusted SQL expressions, and never pass user input to them:

```csharp
var aggregate = new Query()
    .Select("DepartmentId")
    .SelectRaw("COUNT(*)")
    .From("Employees")
    .GroupBy("DepartmentId")
    .HavingRaw("COUNT(*)", ">", 5);

var joined = new Query()
    .Select("u.Id", "o.Total")
    .From("Users", "u")
    .Join("Orders", "o", "u.Id", "=", "o.UserId");
```

Negative `Limit`, `Offset`, and `Top` values are rejected before compilation.

Compound queries apply root ordering and paging to the combined result. Mixed `Union`/`UnionAll` chains stay flat,
preserving outer-row references in correlated subqueries. Nested, locally paged and other mixed operands use derived
tables to preserve their grouping. MySQL/MariaDB rejects correlations from these derived tables to an enclosing query;
the compiler rejects explicit outer qualifiers in such operands with `NotSupportedException`. Move the correlation
outside the grouped operand or keep a flat union chain. Qualify correlated columns explicitly: unqualified columns
and omitted source databases require connection/schema metadata and remain subject to the server's name resolution.
Raw sources retain their index hints, selected partitions, table groups and MariaDB `FOR SYSTEM_TIME` clauses;
these modifiers do not become aliases. MySQL/MariaDB executable comments can change bindings depending on the
server version, so fragments containing them defer correlation binding to the server. The original SQL is preserved.

## Paging

`KeysetPagination` pages by key values (seek paging), so page 1,000 costs the same as page 1 when an index covers the keys. `OffsetPagination` supports jumping to any page but reads every earlier row. Both return a copy of the source query with dialect-correct `TOP`/`LIMIT`/`FETCH`, fetch one extra row to detect the next page, and hand back an opaque, URL-safe cursor. Compile page queries with `CompileWithParameters` so cursor values are sent as parameters.

```csharp
var paging = new KeysetPagination(100, KeysetColumn.Desc("CreatedUtc"), KeysetColumn.Asc("Id"));
var source = new Query().Select("Id", "CreatedUtc", "Message").From("Events").Where("Zone", zone);

// CompileWithNamedParameters returns parameters keyed by placeholder (@p0…, or :p0… for Oracle).
var (sql, parameters) = paging.CreatePageQuery(source, cursor).CompileWithNamedParameters(SqlDialect.SQLite);
using var sqlite = new DBAClientX.SQLite { ReturnType = ReturnType.DataTable };
var table = (DataTable)(await sqlite.QueryAsync(path, sql, parameters))!;
var page = paging.CreatePage(table); // page.Items, page.NextCursor (null on the last page)
```

To read a whole result page by page with bounded memory, let the pagination drive a typed stream. `StreamAsync` yields rows across pages; `ReadPagesAsync` yields pages with their cursors, so a consumer can stop and resume:

```csharp
var paging = new KeysetPagination(5_000, KeysetColumn.Desc<long>("CreatedUtcMs"), KeysetColumn.Asc<long>("Id"));
await foreach (var evt in paging.StreamAsync(
    source,
    SqlDialect.SQLite,
    (sql, parameters, ct) => sqlite.QueryStreamAsync(path, sql, DbaRecordMapper.For<EventRow>(), parameters, cancellationToken: ct),
    evt => new object?[] { evt.CreatedUtcMs, evt.Id })) {
    // memory stays bounded by the page size
}
```

Automatic keyset streaming checks that every row advances, including within a page. Numeric, boolean and temporal keys with matching codec-normalized runtime types use their natural ordering with each column's direction. Mixed numeric storage types (for example, SQLite INTEGER and REAL in one key column), text, GUID, binary and provider-specific keys require a database-specific comparator. For these keys, set `CompareKeys` to compare complete key tuples in the database's ordering; return a positive value when the first tuple comes after the second. This avoids assuming that CLR string or GUID ordering matches the database collation. Floating-point keys containing `NaN` also require `CompareKeys`: PostgreSQL, for example, sorts `NaN` after every other value, whereas CLR comparison puts it first. The default path rejects `NaN` keys, including a single row or a resume cursor, before yielding a page. Cancellation stops both page queries and rows already buffered in the current page.

`QueryParameters.ToDictionary(values, dialect)` converts the positional values from `CompileWithParameters` into the same named shape.

Keyset columns must be unquoted, non-null and unique together (end with the primary key). The source query must not set `ORDER BY` (keyset), `Limit`, `Offset`, `Top`, or `UNION`; offset paging requires `ORDER BY` on a unique column set.

A key can sort under a collation or by an expression, in both the seek condition and `ORDER BY`: `KeysetColumn.Asc("Name").WithCollation("DBX_NOCASE")` sorts without case (with `SQLiteUnicodeText` registered), and `KeysetColumn.Expression("+\"Seen\"", "Seen", descending: true)` sorts by a column while SQLite's unary plus keeps that column's index from choosing the plan. Expressions are trusted SQL. Both can make different rows equal, so the last key must be a plain unique column: `new KeysetPagination(100, new[] { KeysetColumn.Asc("Name").WithCollation("NOCASE") }, KeysetColumn.Asc("Id"))`.

- Keyset page queries must be compiled with `CompileWithParameters`; `Compile()` throws, because literal SQL loses precision such as fractional seconds.
- Cursors are unsigned by default, so treat them as untrusted input. Declare key types (`KeysetColumn.Asc<long>("Id")`, matching the CLR type the provider returns) to reject cursor values of another type, and set `SigningKey` (32 random bytes kept on the server and used only for paging) to reject any modified cursor. Signing proves the server issued a cursor; it does not authorize access, so keep applying the caller's filters. For offset paging, also cap the offset you accept.
- SQL Server sends `DateTime` parameters as `datetime` (1/300 s precision). For `datetime2` keys, set `UseDateTime2ForDateTimeParameters = true` on the `SqlServer` client or pass an explicit `SqlDbType.DateTime2` parameter type, so page boundaries do not repeat or skip rows.

## Declared category order on SQLite

`SqlValueRank` gives raw text categories an explicit ordinal rank without putting their values into SQL. Reuse the
immutable declaration in a projection, an offset query's order, or a keyset key. SQLite is the qualified dialect;
compiling a rank for another dialect throws `NotSupportedException`. Existing non-rank queries retain their provider behavior.

The Core rank APIs and SQLite collation are included in the libraries' maintained `net472` (Windows),
`netstandard2.1`, `net8.0` and `net10.0` targets. The SQLite dialect restriction is the same on every target.

```csharp
using DBAClientX;
using DBAClientX.QueryBuilder;

string? cursor = null; // Use the previous page's NextCursor to continue.
var rank = SqlValueRank.Ordinal("state", new[] { "validation-failed", "act", "confirm", "smtp-starttls-25" });
var source = new Query().Select("id", "state").SelectValueRank(rank, "state_rank")
    .From("review_records").WhereNotNull("state");
var paging = new KeysetPagination(25, new[] {
    KeysetColumn.ValueRank(rank, "state_rank"),
    KeysetColumn.Asc<string>("state").WithCollation(SQLiteUnicodeText.OrdinalCollation)
}, KeysetColumn.Asc<long>("id"));
var (sql, parameters) = paging.CreatePageQuery(source, cursor).CompileWithNamedParameters(SqlDialect.SQLite);
```

Tokens are copied and bound by the compiler in SELECT, ORDER BY and every seek occurrence. Case and whitespace are
significant, including under a column's `NOCASE` collation. Declaration position is the integral rank; unknown values
and null have rank `Tokens.Count`. The raw token breaks ties within that fallback rank, followed by the unique key.
Selected raw category values are unchanged. SQLite returns ranks as `long`; the keyset factory declares that type.
Rank keys cannot be the last unique key, and changing token values or declaration order invalidates existing rank cursors.

Register `SQLiteUnicodeText.Register(connection)` through `SQLite.ConfigureConnection` on each connection. It installs
`DBX_ORDINAL` alongside the existing functions and `DBX_NOCASE`. `DBX_ORDINAL` matches UTF-16 code-unit order, including
supplementary characters: SQLite's UTF-8 `BINARY` sort alone does not. Ordering and seek use the same collation; a
text index must use that collation to serve the text order. This does not guarantee index support for the full bound
rank expression. The ordinal callback uses provider-managed strings and can allocate.

For offset/all-row queries, use `OrderByValueRank(rank, descending)` followed by the safely quoted raw column under
`DBX_ORDINAL` and the remaining stable keys. For example, `OrderByRaw("\"state\" COLLATE DBX_ORDINAL")` is trusted structure
only; category tokens still belong exclusively to the bound descriptor. Add explicit null-last ordering if nulls must
appear last in either direction. Keyset paging continues to require non-null keys. An id-only seek/count query can omit
the rank projection when it already has a cursor's key values; normal page materialization selects the rank alias.

Declarations contain 1–512 ordinally distinct, nonempty valid-Unicode tokens, at most 4,096 UTF-16 units each and
1,048,576 units total. Nonempty whitespace tokens are preserved. Backend bind limits still apply when a multi-column
seek repeats a declaration. Literal `Compile()` refuses rank expressions; use parameterized compilation. Direct compound
rank ordering is unsupported: order an ordinary derived SELECT instead.

The [category-rank example](../DbaClientX.Examples/CategoryValueRankExample.cs) reads an existing
`review_records(id INTEGER PRIMARY KEY, state TEXT)` table through the canonical SQLite client, opened read-only:

```sh
dotnet run --project DbaClientX.Examples --framework net8.0 -- valuerank existing-review.db
```

The examples project targets `net8.0` and `net10.0`; select either installed target explicitly. Pass its printed cursor
as the next argument to continue the same order. Null states are excluded from this keyset example. It creates no
database or schema.

## Back up and restore SQL Server databases

The SQL Server provider creates dedicated checksummed full, differential and log backups, preflights pinned single-backup or ordered chain plans, restores to new database names with explicit file relocation, and runs full or physical-only CHECKDB. See the [SQL Server recovery example](../DbaClientX.SqlServer/README.md#back-up-restore-and-check-a-database) for the separate verification, restore and integrity steps, required permissions and cleanup responsibilities.
