# DbaClientX - Multi-provider database client for .NET and PowerShell

DbaClientX is a lightweight database client for .NET and PowerShell. It keeps the database-specific work in provider libraries and exposes a small PowerShell surface for pleasant data movement, query execution, transactions, and bulk writes.

## NuGet Packages

[![DBAClientX.Core](https://img.shields.io/nuget/v/DBAClientX.Core?label=DBAClientX.Core)](https://www.nuget.org/packages/DBAClientX.Core)
[![DBAClientX.SqlServer](https://img.shields.io/nuget/v/DBAClientX.SqlServer?label=SQL%20Server)](https://www.nuget.org/packages/DBAClientX.SqlServer)
[![DBAClientX.PostgreSql](https://img.shields.io/nuget/v/DBAClientX.PostgreSql?label=PostgreSQL)](https://www.nuget.org/packages/DBAClientX.PostgreSql)
[![DBAClientX.MySql](https://img.shields.io/nuget/v/DBAClientX.MySql?label=MySQL)](https://www.nuget.org/packages/DBAClientX.MySql)
[![DBAClientX.SQLite](https://img.shields.io/nuget/v/DBAClientX.SQLite?label=SQLite)](https://www.nuget.org/packages/DBAClientX.SQLite)
[![DBAClientX.Oracle](https://img.shields.io/nuget/v/DBAClientX.Oracle?label=Oracle)](https://www.nuget.org/packages/DBAClientX.Oracle)
[![DbaClientX.AzureTables](https://img.shields.io/nuget/v/DbaClientX.AzureTables?label=Azure%20Tables)](https://www.nuget.org/packages/DbaClientX.AzureTables)

## PowerShell Module

[![PowerShell Gallery version](https://img.shields.io/powershellgallery/v/DbaClientX.svg)](https://www.powershellgallery.com/packages/DbaClientX)
[![PowerShell Gallery preview](https://img.shields.io/powershellgallery/v/DbaClientX.svg?label=powershell%20gallery%20preview&colorB=yellow&include_prereleases)](https://www.powershellgallery.com/packages/DbaClientX)
[![PowerShell Gallery platforms](https://img.shields.io/powershellgallery/p/DbaClientX.svg)](https://www.powershellgallery.com/packages/DbaClientX)
[![PowerShell Gallery downloads](https://img.shields.io/powershellgallery/dt/DbaClientX.svg)](https://www.powershellgallery.com/packages/DbaClientX)

## Two Brands In One Repository

DbaClientX remains the database and data-movement product. Its .NET packages and `DbaClientX` PowerShell module keep their existing version family and `DbaX` commands.

FabricClientX is a sibling product for Microsoft Fabric and Power BI automation. Its `FabricClientX` PowerShell module and .NET packages share a version and release independently of DbaClientX.

See [`Module-FabricClientX`](Module-FabricClientX) for the intended command surface and [`docs/architecture-decision.md`](docs/architecture-decision.md) for the ownership boundary.

## Project Information

[![Test .NET](https://github.com/EvotecIT/DbaClientX/actions/workflows/test-dotnet.yml/badge.svg)](https://github.com/EvotecIT/DbaClientX/actions/workflows/test-dotnet.yml)
[![Test PowerShell](https://github.com/EvotecIT/DbaClientX/actions/workflows/test-powershell.yml/badge.svg)](https://github.com/EvotecIT/DbaClientX/actions/workflows/test-powershell.yml)
[![license](https://img.shields.io/github/license/EvotecIT/DbaClientX.svg)](https://github.com/EvotecIT/DbaClientX)

## Author and Community

[![Blog](https://img.shields.io/badge/Blog-evotec.xyz-2A6496.svg)](https://evotec.xyz/hub)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-pklys-0077B5.svg?logo=LinkedIn)](https://www.linkedin.com/in/pklys)
[![Discord](https://img.shields.io/discord/508328927853281280?style=flat-square&label=discord%20chat)](https://evo.yt/discord)

## What it's all about

DbaClientX provides provider connections, query execution, transactions, metadata, and bulk-copy commands for scripts and .NET code. It works with normal tabular inputs such as `DataTable`, `DataView`, `IDataReader`, `DataRow`, hashtables, regular objects, and rows imported from CSV or Excel with PSWriteOffice.

The PowerShell module stays small and operator-friendly; the heavy database logic remains in C#. That keeps user scripts clean without forcing people to pick low-level parser settings just to get good performance.

Use it when you need:

- one codebase for SQL Server, PostgreSQL, MySQL, SQLite, Oracle, and Azure Tables
- sync and async query execution
- consistent caller cancellation across query, scalar, non-query, reader, streaming, stored procedure, and bulk APIs; provider-specific cancellation failures are normalized to `OperationCanceledException` with the caller's token
- parameterized commands and provider-specific parameter type preservation
- transaction helpers that commit on success and roll back on failure
- provider-native bulk insert paths for staging tables and direct table writes
- owned forward-only readers for bounded consumers such as OfficeIMO.Data.Arrow
- provider-neutral metadata discovery for databases, tables, views, columns, indexes, foreign keys, and routines without SQL Server Management Objects
- PowerShell cmdlets for quick scripts, scheduled jobs, and data movement

## Supported Providers

| Provider | NuGet package | PowerShell query cmdlets | Bulk write | Transaction helper |
| --- | --- | --- | --- | --- |
| SQL Server | [DBAClientX.SqlServer](https://www.nuget.org/packages/DBAClientX.SqlServer) | `Invoke-DbaXQuery`, `Invoke-DbaXNonQuery` | `Write-DbaXTableData -Provider SqlServer` | `Invoke-DbaXTransaction` |
| PostgreSQL | [DBAClientX.PostgreSql](https://www.nuget.org/packages/DBAClientX.PostgreSql) | `Invoke-DbaXPostgreSql`, `Invoke-DbaXPostgreSqlNonQuery` | `Write-DbaXTableData -Provider PostgreSql` | `Invoke-DbaXPostgreSqlTransaction` |
| MySQL | [DBAClientX.MySql](https://www.nuget.org/packages/DBAClientX.MySql) | `Invoke-DbaXMySql`, `Invoke-DbaXMySqlNonQuery`, `Invoke-DbaXMySqlScalar` | `Write-DbaXTableData -Provider MySql` | `Invoke-DbaXMySqlTransaction` |
| SQLite | [DBAClientX.SQLite](https://www.nuget.org/packages/DBAClientX.SQLite) | `Invoke-DbaXSQLite` | `Write-DbaXTableData -Provider SQLite` | `Invoke-DbaXSQLiteTransaction` |
| Oracle | [DBAClientX.Oracle](https://www.nuget.org/packages/DBAClientX.Oracle) | `Invoke-DbaXOracle`, `Invoke-DbaXOracleNonQuery`, `Invoke-DbaXOracleScalar` | `Write-DbaXTableData -Provider Oracle` | `Invoke-DbaXOracleTransaction` |
| Azure Storage Tables / Cosmos DB Table API | [DbaClientX.AzureTables](https://www.nuget.org/packages/DbaClientX.AzureTables) | `Get-DbaXAzureTableEntity` | `Write-DbaXAzureTableEntity` | Same-partition transactions through the adapter |

## Data Movement

Start with the job you need to finish:

| You need to... | Use this | Notes |
| --- | --- | --- |
| Write PowerShell objects, `DataTable`, `DataView`, `IDataReader`, or Excel-imported rows to a table | `Write-DbaXTableData` | Uses provider-native database writes |
| Load a SQL Server staging table and let the command create the table, map columns, lock the table, preserve identities/nulls, fire triggers, check constraints, or report progress | `Write-DbaXTableData -Provider SqlServer` | SQL Server-specific knobs map to `SqlServerBulkInsertOptions` |
| Copy one or more tables between database providers | `Copy-DbaXTableData` | Uses reusable copy definitions plus provider adapters |
| Stream Azure Table entities between accounts or Table API endpoints | `Copy-DbaXAzureTableData` | Preserves native continuation tokens and keeps each write transaction inside one partition |
| Query or upsert Azure Table entities from PowerShell | `Get-DbaXAzureTableEntity` / `Write-DbaXAzureTableEntity` | Requires `PartitionKey` and `RowKey`; transaction batches are capped at 100 entities and the service payload limit |
| Export SQL rows to CSV, compressed CSV, or Excel | `Invoke-DbaXQuery -AsDataReader` or `-ReturnType DataTable` plus PSWriteOffice `Export-OfficeCsv` / `Export-OfficeExcel` | Streams or buffers database rows into the file writer |
| Import CSV, compressed CSV, or Excel into SQL Server | PSWriteOffice `Import-OfficeCsv -As DataReader` / `Import-OfficeExcel -As DataReader` plus `Write-DbaXTableData` | Reads the file as tabular data, then bulk-writes it |
| Stream a reader into SQL Server bulk copy | `Write-DbaXTableData -Provider SqlServer -InputObject (, $reader)` | Pass the reader as a single input object with `, $reader` |
| Stream database rows into Apache Arrow | Provider `QueryReaderAsync` plus OfficeIMO.Data.Arrow `ReadArrowBatchesAsync` | DbaClientX owns the connection/reader lifetime; OfficeIMO owns Arrow conversion and managed/C stream export |

CSV and Excel round trips use matching DbaClientX, PSWriteOffice, and OfficeIMO
packages. Use `-PSWriteOfficeModulePath` only when validating a local
PSWriteOffice build.

The PowerShell layer is intentionally thin: it maps friendly parameters to provider-owned C# APIs. Put repeatable database behavior in DbaClientX and keep consumer scripts focused on choosing source data, destination names, and credentials.

## Install

PowerShell:

```powershell
Install-Module DbaClientX -Scope CurrentUser
```

.NET:

```powershell
dotnet add package DBAClientX.Core
dotnet add package DBAClientX.SqlServer
dotnet add package DBAClientX.PostgreSql
dotnet add package DBAClientX.MySql
dotnet add package DBAClientX.SQLite
dotnet add package DBAClientX.Oracle
dotnet add package DbaClientX.AzureTables
```

Install only the provider packages you need.

## PowerShell Usage

### Query SQL Server

```powershell
Invoke-DbaXQuery `
    -Server 'sql01' `
    -Database 'App' `
    -Query 'SELECT TOP (10) * FROM dbo.Users' `
    -Credential $Credential
```

### Read database errors and messages

Errors show what the server reported, the way SQL Server Management Studio, psql and the mysql client show it, followed by a recommendation when DbaClientX recognizes the failure:

```text
Invoke-DbaXQuery: Msg 137, Level 15, State 2, Line 2
Must declare the scalar variable "@@version2".
  Recommendation: Declare the variable in the statement or supply a matching query parameter.
```

SQL Server `PRINT` output and low-severity `RAISERROR` messages are written to the verbose stream, so add `-Verbose` to see them. Server messages can name objects and include data values, for example a duplicate key. To keep them out of error records that end up in shared logs, set `$DbaXRedactProviderMessages = $true`; the error code, SQLSTATE and category are still reported.

### Run scripts across servers

`Invoke-DbaXQuery` and `Invoke-DbaXNonQuery` split scripts on `GO` the way SQL Server Management Studio does, keep temp tables and session settings across batches, and accept several servers from the parameter or the pipeline. Add `-Stream` to write rows as they are read, on Windows PowerShell 5.1 and PowerShell 7.

```powershell
'sql01', 'sql02' | Invoke-DbaXQuery -Database 'App' -InputFile '.\Reports\Sessions.sql' -AppendServerInstance
```

`-SqlCredential` works wherever `-Credential` does. Coming from dbatools? See [Coming from dbatools](docs/coming-from-dbatools.md).

### Back up, restore and check SQL Server databases

```powershell
Backup-DbaXDatabase -SqlInstance 'sql01' -Database 'App' -Path 'D:\Backups' -CopyOnly |
    Restore-DbaXDatabase -DatabaseName 'App_Verify' -DestinationDirectory 'D:\Data' |
    Test-DbaXDatabaseIntegrity
```

Backups go to new, verified files and are never written over an existing file. Restores always create a new database and never use `REPLACE`. `Test-DbaXBackup` runs `RESTORE VERIFYONLY` on existing files.

### Query Other Providers

```powershell
Invoke-DbaXPostgreSql -Server 'pg01' -Database 'app' -Query 'select * from users limit 10' -Credential $Credential
Invoke-DbaXMySql -Server 'mysql01' -Database 'app' -Query 'select * from users limit 10' -Credential $Credential
Invoke-DbaXOracle -Server 'ora01' -Database 'service' -Query 'select * from users fetch first 10 rows only' -Credential $Credential
Invoke-DbaXSQLite -Database '.\app.db' -Query 'select * from users limit 10'
```

Filter in SQLite when you only need matching rows. This query returns administrators to the pipeline:

```powershell
Invoke-DbaXSQLite -Database './app.db' `
    -Query 'SELECT Name, Role FROM Users WHERE Role COLLATE BINARY = @Role' `
    -Parameters @{ Role = 'Admin' } |
    Select-Object Name
```

The following retrieves every user's name and role before PowerShell filters them:

```powershell
Invoke-DbaXSQLite -Database './app.db' -Query 'SELECT Name, Role FROM Users' |
    Where-Object Role -CEQ 'Admin' |
    Select-Object Name
```

Both examples use case-sensitive equality. On PowerShell 7, `-Stream` emits query rows without buffering the entire result, but downstream `Where-Object` still processes rows SQLite could exclude. Windows PowerShell 5.1 does not support `-Stream` for this cmdlet.

`-ReadOnly` opens a SQLite database with `Mode=ReadOnly`, so statements that modify it fail and a missing file is not created (SQLite may still create `-wal`/`-shm` files next to a WAL database). Use it to inspect a database that a running service owns:

```powershell
Invoke-DbaXSQLite -Database 'C:\ProgramData\App\monitoring.db' -Query 'select count(*) as Probes from ProbeResults' -ReadOnly
```

`-Database` accepts a file path or a file-backed connection string with one source key (`Data Source`, `DataSource`, `Filename`, or `FullUri`). Read-only connection strings retain options such as `Password`, `Cache`, and `Default Timeout`; `Mode` and `Pooling` are overridden. Explicit connection options take precedence over file-URI query hints. Conflicting source aliases and in-memory databases are rejected. Validation failures warn and return under `-ErrorAction Continue`, and terminate under `Stop`. Connection options are kept out of confirmation targets and error targets. `VACUUM INTO` can still write a separate output file.

### Azure Tables

Azure queries expose the provider continuation tokens through `-AsPage`; ordinary use streams all returned entities:

```powershell
$daily = Get-DbaXAzureTableEntity `
    -ConnectionString $sourceConnectionString `
    -TableName Reports `
    -Filter "PartitionKey eq 'daily'"

$daily | Write-DbaXAzureTableEntity `
    -ConnectionString $archiveConnectionString `
    -TableName ReportsArchive `
    -WriteMode UpsertReplace `
    -PassThru
```

Use `Copy-DbaXAzureTableData` for a streaming account-to-account copy. Row-count verification is enabled by default and performs additional full-table scans; use `-NoVerify` when that cost is not appropriate. `-ClearDestination` is explicit and is rejected when any destination would clear a source used elsewhere in the same copy plan. The shared adapter applies Azure Storage or Cosmos DB Table API table-name casing rules; this safety decision is not duplicated in the PowerShell cmdlet.

Adapter authors must return `DbaTableCopyPage` from `IDbaTableCopySource.ReadPageAsync`, carrying the provider's opaque continuation token in the page result. The offset constructor on `DbaTableCopyPageRequest` remains temporarily available for callers, but provider implementations should no longer invent paging state in consumers.

### Verified and resumable database copies

The .NET table-copy engine supports bounded keyset pages, content verification, and atomic destination checkpoints for SQL Server, PostgreSQL, MySQL, Oracle, and SQLite. Define an ascending, unique, non-null key that is preserved in the destination, then enable the required options:

Continuation tokens support provider-neutral scalar keys, including arbitrary-precision decimals, network addresses/prefixes, and calendar intervals. PostgreSQL arrays, ranges, multiranges, geometry values, and other provider-native values without a lossless token representation are rejected when selected as paging keys; use a supported scalar key or disable keyset pagination. Ordinary unquoted Oracle snake-case keys follow Oracle's uppercase identifier folding.

```csharp
var definition = new DbaTableCopyDefinition("SourceRows", "dbo.ArchiveRows", new[] { "Id" })
{
    UseKeysetPagination = true
};
var options = new DbaTableCopyOptions
{
    VerifyContent = true,
    CheckpointId = migrationId, // Persist this identifier outside the process.
    Resume = resume,
    KeepIdentity = true,
    PageSize = 10_000,
    MaxPageBytes = 32L * 1024 * 1024,
    BulkCopyTimeout = 600
};
var result = await new DbaTableCopyEngine().CopyAsync(sourceAdapter, destinationAdapter,
    new[] { definition }, options, cancellationToken);
```

Create the destination schema first and keep its writers stopped during migration. Verified copies require empty destination tables unless `ClearDestination` explicitly discards their contents. The engine validates source contents and destination state before clearing tables. Each page and its checkpoint commit together in the destination database's checkpoint table (`dbo.DbaClientX_TableCopyCheckpoints` on SQL Server, `DbaX_TableCopyCheckpoints` on Oracle, and `DbaClientX_TableCopyCheckpoints` in the current schema/database on PostgreSQL, MySQL, and SQLite). Resume rereads the source and committed destination rows and refuses changed contents or definitions. A preflight interruption with no checkpoint may resume only into empty destination tables. Changing page size or timeouts does not require a new migration identifier.

MySQL atomic checkpoints require both the destination and DbaClientX checkpoint tables to use InnoDB. DbaClientX creates its checkpoint table with InnoDB and rejects nontransactional destination engines before it clears or writes destination rows. Standalone MySQL bulk inserts also require InnoDB and use an owned transaction so conversion warnings roll back instead of silently committing coerced values.

If initial destination clearing is interrupted, resume refuses nonempty tables that have no checkpoint. Confirm that the destination can still be discarded, then restart with a new checkpoint identifier and `ClearDestination` enabled.

Content verification compares row counts and a SHA-256 multiset checksum over the copied columns. It normalizes numeric widths and booleans, preserves exact strings, nulls, binary values, and `datetimeoffset` offsets, and tolerates different provider sort orders. It does not verify excluded columns, triggers, permissions, or schema equivalence. Preflight rejects missing copied columns, generated columns in the write projection, and required destination columns without a supplied value or default. SQL Server verified writes preserve nulls and check constraints.

MySQL `DECIMAL` and Oracle `NUMBER`/`FLOAT` values beyond `System.Decimal` precision are carried losslessly through content hashes and continuation tokens to compatible native destinations. MySQL accepts its full 65-digit range; Oracle accepts MySQL decimals through 38 digits. Wider MySQL decimals are rejected before Oracle writes unless the column is excluded or explicitly converted to `String`. Copies to other providers reject declarations beyond `System.Decimal` before writing unless projected portably. PostgreSQL table copy fails before writing when a `numeric` declaration can exceed `System.Decimal`; project that column to text or apply an explicit provider-neutral conversion.

Oracle bulk and transactional writes apply the same provider-neutral conversions for GUID/RAW, date/time, interval, unsigned, and arbitrary-precision numeric values. Source compatibility checks resolve local and public synonyms before inspecting the underlying object and reject remote database-link synonyms. BC `DATE` values and unsupported binary floating-point special values fail before paging unless the affected column is excluded or has a supported portable projection.

PostgreSQL reads preserve native interval month, day, and microsecond components in `DbaCalendarInterval`; PostgreSQL bulk writes rehydrate them without approximating calendar months as fixed-duration `TimeSpan` values. Oracle `INTERVAL YEAR TO MONTH` values continue to use `DbaYearMonthInterval` and rehydrate as native Oracle values. PostgreSQL destinations accept declarations through eight leading year digits, whose possible month values fit Npgsql's 32-bit representation; wider declarations and other destinations require exclusion or explicit `String` conversion. Excluded Oracle columns are skipped during page materialization, so an unrepresentable excluded temporal or locator value cannot fail an otherwise valid copy.

Supported PostgreSQL arrays, geometric, range/multirange, text-search, bit-string, and other provider-native values remain lossless when the destination is PostgreSQL. PostgreSQL `inet` host addresses retain their original prefix lengths rather than being widened to host-only `/32` or `/128` values. Copies to other providers reject provider-native declarations before writing unless the column is excluded or explicitly converted to `String`. Excluded non-key PostgreSQL columns are not materialized, so unsupported numeric shapes and special values in an omitted column do not abort an otherwise valid copy.

PostgreSQL enum and enum-array columns require an Npgsql enum mapping that the table-copy adapter cannot accept safely from a caller. DbaClientX therefore rejects those columns during source metadata validation, before reading a page or changing the destination. Cast or omit them in a provider-side source view before copying.

With `ClearDestination`, SQL Server, PostgreSQL, MySQL, Oracle, and SQLite validate every projected source page against the real destination before committed destination rows are removed. Related definitions share one rollback-only transaction: destinations are cleared in reverse definition order and projected rows are validated in forward order, matching the real dependency-safe copy. This extra preflight pass catches cross-page uniqueness and destination-constraint failures without retaining all projected pages in memory. Because sequence, identity, auto-increment, and trigger side effects are not reliably reversible on every provider, destructive preflight rejects unsafe generator or trigger shapes. SQL Server also follows cascading-delete relationships when checking for rollback-unsafe child-table triggers. MySQL rejects explicit auto-increment values at or above the destination's current next value because even a rolled-back insert can advance that counter. Non-clearing copies perform metadata-only schema preflight so validation does not invoke destination generators or triggers before the real write. Project non-generating values, remove triggers for a destructive migration, or copy without `ClearDestination`.

Content verification preserves non-zero `DateTimeOffset` offsets in addition to the UTC instant. A destination that normalizes `2026-09-21 12:00 +02:00` to `2026-09-21 10:00 +00:00` therefore no longer verifies as semantically identical.

For verified or resumable SQL Server copies, set identity preservation through `DbaTableCopyOptions.KeepIdentity` and column mappings through `DbaTableCopyDefinition.ColumnMappings`. These settings are part of the checkpoint contract. SQL bulk destination names must match the physical column casing; map source `id` to destination `ID` explicitly even when the database uses a case-insensitive collation. Adapter-level mappings and the `FireTriggers` or `AllowEncryptedValueModifications` bulk flags are rejected in this mode. Ordinary copies retain adapter mappings and automatic table creation. `KeepIdentity` retains supplied identity values; it does not copy schema or replace ordinary key mappings.

Set `DbaProviderTableCopyAdapterOptions.ReadConsistency` to `Snapshot` to hold one provider transaction across the engine call. SQLite uses a deferred read transaction; WAL mode is recommended when writers must continue during the copy. SQL Server validates `ALLOW_SNAPSHOT_ISOLATION` in every database named by the source definitions before reading rows or changing destinations; linked-server sources are not supported in snapshot sessions. PostgreSQL and MySQL use their repeatable-read snapshot semantics. Oracle uses a serializable read transaction. `Serializable` is an alternative where supported and can block writers; SQLite begins an immediate transaction for this mode. `CallerManaged`, the default, leaves source consistency to the caller. A stable SQLite backup remains a useful offline source, and any resumed source must remain unchanged between calls.

MySQL `Snapshot` and `Serializable` source sessions require InnoDB tables. The table-copy engine validates every source definition before reading; callers that open a MySQL read session directly must use the definition-aware overload so the same validation can run.

Source and destination keys must be unique under their own provider's comparison rules. Set `DbaTableCopyDefinition.DestinationOrderByColumns` when destination verification needs a different key, such as a generated binary hash that distinguishes text values SQL collation considers equal. Generated source keys may be excluded from copied content when an explicit destination verification key is supplied. These key settings are part of the checkpoint contract.

Implicit destination keys follow the actual source column names and the same mapping and exclusion rules as copied pages. Exclusions apply to both source and mapped destination names. `Dictionary` mappings and `HashSet` exclusions retain their comparers; other collection implementations use ordinal matching. An exclusion such as ordinal `id` therefore leaves source column `Id` intact. If the projected key is excluded, supply an explicit destination verification key.

`MaxPageBytes` limits estimated payload per keyset page, not total process memory or provider-native buffers. Values are read sequentially and bounded pages fail rather than truncate a row that exceeds the configured limit; raise the limit explicitly for large text or binary payloads. PostgreSQL arrays and other variable-size native objects are rejected before materialization in bounded mode; project them to text or binary, or omit `MaxPageBytes`. Mixed SQLite storage types and embedded null characters in text are preserved, while malformed UTF-8 text is rejected. Full content scans add I/O before and after copying. Checkpoints provide page-level durability, not an all-or-nothing transaction over the entire migration, so an incomplete destination must remain offline.

### Stream database rows into OfficeIMO.Data.Arrow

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

### Build SQL

```powershell
New-DbaXQuery -TableName 'dbo.Users' -Limit 50 -Compile
```

### Discover Metadata

```powershell
Get-DbaXMetadata `
    -Provider SqlServer `
    -Type Table `
    -ConnectionString 'Server=.;Database=master;Encrypt=True;TrustServerCertificate=True;Integrated Security=True'

Get-DbaXMetadata `
    -Provider SQLite `
    -Type Column `
    -ConnectionString '.\app.db' `
    -Table Users

Get-DbaXMetadata `
    -Provider PostgreSql `
    -Type ForeignKey `
    -ConnectionString 'Host=localhost;Database=app;Username=user;Password=secret' `
    -Schema public

Get-DbaXMetadata `
    -Provider Oracle `
    -Type Routine `
    -ConnectionString 'User Id=app;Password=secret;Data Source=localhost/XEPDB1'
```

### Write Table Data

Use `Write-DbaXTableData` when the data is already in PowerShell and the next step is a database table. The command accepts `DataTable`, `DataView`, `IDataReader`, `DataRow`, hashtables, and regular objects from the pipeline. SQL Server `IDataReader` input streams directly into `SqlBulkCopy`; when passing a reader through `-InputObject`, wrap it as `-InputObject (, $reader)` so PowerShell treats it as one object.

Ordinary object input is buffered by default so columns and types can be discovered across all rows. `-BatchSize` controls provider write batches; it does not limit that input buffer. Use `-InputBatchSize` to write bounded groups of individual rows as they arrive:

```powershell
1..100000 | ForEach-Object {
    [pscustomobject]@{ Id = $_; DisplayName = "User $_" }
} | Write-DbaXTableData `
    -Provider SQLite `
    -ConnectionString 'Data Source=app.db' `
    -DestinationTable Users `
    -InputBatchSize 2000 `
    -BatchSize 500 `
    -ErrorAction Stop
```

Create the destination table first (`Id INTEGER PRIMARY KEY, DisplayName TEXT` for this example). The first input batch establishes column names and types. Later batches must use the same columns and non-null value types; property order can differ and null values are allowed. For columns containing only nulls in the first batch, supply typed `DataRow` values or use the default buffered mode. Pipe collections as individual rows; omit `-InputBatchSize` for `DataTable`, `DataView` or `IDataReader` input.

Each input batch is a separate provider call. Completed batches may remain committed if a later batch or upstream command fails; a batch failure stops further writes even with `-ErrorAction Continue`. `-PassThru` reports the total rows only on successful completion. The input limit bounds retained row count, not bytes per row, caller-owned collections or provider buffers.

```powershell
$rows = @(
    [pscustomobject]@{ Id = 1; DisplayName = 'Alice' }
    [pscustomobject]@{ Id = 2; DisplayName = 'Bob' }
)

$rows | Write-DbaXTableData `
    -Provider SqlServer `
    -ConnectionString 'Server=.;Database=App;Encrypt=True;TrustServerCertificate=True;Integrated Security=True' `
    -DestinationTable 'dbo.ImportUsers' `
    -AutoCreateTable `
    -BatchSize 5000 `
    -PassThru
```

Import CSV with PSWriteOffice, then hand the reader to DbaClientX for the SQL Server write:

```powershell
$reader = $null
try {
    $reader = Import-OfficeCsv .\Users.csv -As DataReader -InferSchema
    Write-DbaXTableData `
        -Provider SqlServer `
        -ConnectionString 'Server=.;Database=App;Encrypt=True;TrustServerCertificate=True;Integrated Security=True' `
        -DestinationTable 'dbo.ImportUsers' `
        -InputObject (, $reader) `
        -AutoCreateTable `
        -BatchSize 5000
} finally {
    if ($null -ne $reader) {
        $reader.Dispose()
    }
}
```

For Excel, or for providers that prefer a fully materialized table, use the `DataTable` output shape.

Export SQL rows to CSV or compressed CSV by keeping the database read and file write in their owning libraries:

```powershell
$rows = Invoke-DbaXQuery `
    -Server 'sql01' `
    -Database 'App' `
    -Query 'SELECT Id, DisplayName, CreatedUtc FROM dbo.Users' `
    -ReturnType DataTable `
    -TrustServerCertificate

$rows | Export-OfficeCsv -Path .\Users.csv
$rows | Export-OfficeCsv -Path .\Users.csv.gz -CompressionType GZip
```

For the fastest SQL Server to CSV export path, stream an owned `DbDataReader` from DbaClientX directly into PSWriteOffice and dispose the reader when the file writer is done:

```powershell
$reader = $null
try {
    $reader = Invoke-DbaXQuery `
        -Server 'sql01' `
        -Database 'App' `
        -TrustServerCertificate `
        -Query 'SELECT Id, DisplayName, CreatedUtc FROM dbo.Users' `
        -AsDataReader `
        -ErrorAction Stop
    Export-OfficeCsv -InputObject $reader -Path .\Users.csv
} finally {
    if ($null -ne $reader) {
        $reader.Dispose()
    }
}
```

These examples need PSWriteOffice 3.6.2 or later. Its defaults keep values exact: `Export-OfficeCsv` writes dates and times as ISO 8601 with their full precision, numbers in a form that reads back unchanged, and binary values as base64. `Write-DbaXTableData` loads that text into the matching SQL Server types, including base64 (or `0x...` hex) into binary, `hierarchyid`, `geometry` and `geography` columns, and ISO text with `Z` or an offset into date and `datetimeoffset` columns without shifting it to the local time zone.

CSV writes NULL and an empty string the same way, and empty fields load as NULL into numeric, date, `bit`, `uniqueidentifier` and binary columns. When a text column must keep NULL apart from an empty string, pass `-NullValue '\N'` to both `Export-OfficeCsv` and `Import-OfficeCsv`; a text value that is literally `\N` then also loads as NULL. A zero-length binary value, which includes the root `hierarchyid`, loads as NULL either way.

MySQL (`SELECT ... INTO OUTFILE`, `mysqldump --tab`) writes NULL as `\N` and puts a backslash before a backslash, an enclosing quote, a delimiter or a line break in the data. PSWriteOffice decodes those escapes only inside quoted fields, so export with `FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '\\'` and read the file with `Import-OfficeCsv -EscapeCharacter '\' -NullValue '\N'`; quotes, commas, backslashes, NULL and empty text load unchanged, but a line break inside a value keeps the backslash before it. MySQL's default tab-separated output has no quotes, and PSWriteOffice does not decode its escapes: read it with ``-Delimiter "`t" -QuoteParsingMode None -NullValue '\N'`` only when no value contains a tab, a line break or a backslash. `-QuoteCharacter` covers dialects that quote with another character.

Excel keeps dates and times to the millisecond and text to 32,767 characters, so `datetime2(7)` and `time(7)` values lose their last digits and longer `nvarchar(max)` or `varbinary(max)` values fail the export. `datetimeoffset` values are written as ISO text and numbers with more than 15 digits as text, so both load back unchanged. CSV and Excel both store `sql_variant` values as text.

SQL Server writes keep NULL values (pass `-UseColumnDefaultsForNulls` to let column defaults fill them). Results return `decimal(29..38)` columns as `SqlDecimal` and `hierarchyid`/`geometry`/`geography` as their serialized bytes, which write back unchanged. Copy `sql_variant` columns from an `Invoke-DbaXQuery -AsDataReader` reader to keep their base types; SqlBulkCopy cannot load tables that have a sparse column set.

Load compressed CSV back into SQL Server with the same streaming table-write command:

```powershell
$reader = $null
try {
    $reader = Import-OfficeCsv .\Users.csv.gz -CompressionType GZip -As DataReader -InferSchema
    Write-DbaXTableData `
        -Provider SqlServer `
        -ConnectionString 'Server=.;Database=App;Encrypt=True;TrustServerCertificate=True;Integrated Security=True' `
        -DestinationTable 'dbo.ImportUsers' `
        -InputObject (, $reader) `
        -AutoCreateTable `
        -BatchSize 5000
} finally {
    if ($null -ne $reader) {
        $reader.Dispose()
    }
}
```

The same database write path accepts Excel-imported readers:

```powershell
$reader = Import-OfficeExcel .\Users.xlsx -As DataReader
try {
    Write-DbaXTableData `
        -Provider SqlServer `
        -ConnectionString 'Server=.;Database=App;Encrypt=True;TrustServerCertificate=True;Integrated Security=True' `
        -DestinationTable 'dbo.ImportUsers' `
        -InputObject (, $reader) `
        -AutoCreateTable `
        -TableLock
} finally {
    $reader.Dispose()
}
```

Run the full SQL Server -> file -> SQL Server examples when you want to prove both sides together:

```powershell
.\Module\Examples\Example.CsvRoundTrip.ps1 -Server localhost -Database tempdb -RowCount 100 -KeepArtifacts
.\Module\Examples\Example.ExcelRoundTrip.ps1 -Server localhost -Database tempdb -RowCount 100 -KeepArtifacts
```

The examples create SQL Server source rows, export them to a `.csv` or `.xlsx` file with PSWriteOffice, import the file back as a streaming reader, write to SQL Server with `-AutoCreateTable`, and fail if any row count does not match.

When another library already gives you an `IDataReader`, pass the reader as one object so the SQL Server path stays streaming:

```powershell
Write-DbaXTableData `
    -Provider SqlServer `
    -ConnectionString 'Server=.;Database=App;Encrypt=True;TrustServerCertificate=True;Integrated Security=True' `
    -DestinationTable 'dbo.ImportUsers' `
    -InputObject (, $reader) `
    -BatchSize 5000 `
    -TableLock
```

When the destination table has SQL Server-specific requirements, opt into the needed knobs explicitly:

```powershell
$customerTable | Write-DbaXTableData `
    -Provider SqlServer `
    -ConnectionString 'Server=sql01;Database=warehouse;Encrypt=True;TrustServerCertificate=True;Integrated Security=True' `
    -DestinationTable 'staging.Customers' `
    -AutoCreateTable `
    -ColumnMap @{ CustomerName = 'DisplayName'; CustomerId = 'Id' } `
    -TableLock `
    -KeepIdentity `
    -KeepNulls `
    -NotifyAfter 5000 `
    -PassThru
```

Keep file-format conversion in the owning library. DbaClientX does small PowerShell input shaping: `TimeSpan` values stay scalar, scalar pipeline input becomes a `Value` column, and a single enumerable input expands into rows. For richer Excel, CSV, JSON, or document rules, shape the data first and pass DbaClientX a `DataTable`, `IDataReader`, or object stream.

### Use Transactions

```powershell
Invoke-DbaXTransaction -Server 'sql01' -Database 'App' -ScriptBlock {
    param($client)

    $client.ExecuteNonQuery(
        'sql01',
        'App',
        $true,
        'UPDATE dbo.Users SET IsActive = 1 WHERE Id = 1',
        $null,
        $true
    )
}
```

Transaction helpers honor `-WhatIf` and `-Confirm`, commit when the script block succeeds, roll back on failure, and dispose the provider client in `finally`.

## SQL Server Benchmarks

Current workstation timings are below: medians of ten measured iterations after two warmups on
PowerShell 7.6.10, SQL Server 2025 Standard on the same machine, dbatools 2.8.2, PSWriteOffice 3.5.2
and ImportExcel 7.8.10, pinned to one 16-processor CPU domain. Every lane validates its rows on the server.
Commands, measured operations, validation, and artifact details are in
[SQL Server benchmark notes](docs/sqlserver-benchmark-notes.md).

### Write Benchmark

<!-- sqlserver-data-movement-write-benchmark:start -->
| Scenario | Variables | Host | Operation | DbaClientX | dbatools | Result |
| --- | --- | --- | --- | ---: | ---: | --- |
| 25000 rows / batch 5000 / Class | BatchSize=5000, InputKind=Class, RowCount=25000 | Core-7.6.10 | Write | 1.00x (349ms) | 5.54x (1.93s) | DbaClientX fastest |
| 25000 rows / batch 5000 / DataTable | BatchSize=5000, InputKind=DataTable, RowCount=25000 | Core-7.6.10 | Write | 1.00x (42ms) | 1.26x (54ms) | DbaClientX fastest |
| 25000 rows / batch 5000 / PSCustomObject | BatchSize=5000, InputKind=PSCustomObject, RowCount=25000 | Core-7.6.10 | Write | 1.00x (336ms) | 5.15x (1.73s) | DbaClientX fastest |
| 250000 rows / batch 5000 / DataTable | BatchSize=5000, InputKind=DataTable, RowCount=250000 | Core-7.6.10 | Write | 1.00x (212ms) | 1.09x (231ms) | DbaClientX fastest |
| 250000 rows / batch 50000 / DataTable | BatchSize=50000, InputKind=DataTable, RowCount=250000 | Core-7.6.10 | Write | 1.00x (145ms) | 1.46x (211ms) | DbaClientX fastest |
| 250000 rows / batch 50000 / Class | BatchSize=50000, InputKind=Class, RowCount=250000 | Core-7.6.10 | Write | 1.00x (6.33s) | 4.05x (25.64s) | DbaClientX fastest |
| 250000 rows / batch 50000 / PSCustomObject | BatchSize=50000, InputKind=PSCustomObject, RowCount=250000 | Core-7.6.10 | Write | 1.00x (6.90s) | 3.30x (22.82s) | DbaClientX fastest |
<!-- sqlserver-data-movement-write-benchmark:end -->

### Read Benchmark

<!-- sqlserver-data-movement-read-benchmark:start -->
| Scenario | Variables | Host | Operation | DbaClientX | dbatools | Result |
| --- | --- | --- | --- | ---: | ---: | --- |
| 25000 rows / DataTableAll | ReadShape=DataTableAll, RowCount=25000 | Core-7.6.10 | Read | 1.00x (23ms) | 1.81x (41ms) | DbaClientX fastest |
| 25000 rows / PSObjectAll | ReadShape=PSObjectAll, RowCount=25000 | Core-7.6.10 | Read | 1.00x (164ms) | 1.35x (221ms) | DbaClientX fastest |
| 250000 rows / DataTableAll | ReadShape=DataTableAll, RowCount=250000 | Core-7.6.10 | Read | 1.00x (274ms) | 1.52x (416ms) | DbaClientX fastest |
| 250000 rows / PSObjectAll | ReadShape=PSObjectAll, RowCount=250000 | Core-7.6.10 | Read | 1.00x (3.25s) | 1.08x (3.52s) | DbaClientX fastest |
<!-- sqlserver-data-movement-read-benchmark:end -->

### Table Copy Benchmark

<!-- sqlserver-data-movement-copy-benchmark:start -->
| Scenario | Variables | Host | Operation | DbaClientX | dbatools | Result |
| --- | --- | --- | --- | ---: | ---: | --- |
| 25000 rows / batch 5000 / table copy | BatchSize=5000, RowCount=25000 | Core-7.6.10 | Copy | 1.00x (41ms) | 2.89x (118ms) | DbaClientX fastest |
| 25000 rows / batch 50000 / table copy | BatchSize=50000, RowCount=25000 | Core-7.6.10 | Copy | 1.00x (36ms) | 3.27x (117ms) | DbaClientX fastest |
| 250000 rows / batch 5000 / table copy | BatchSize=5000, RowCount=250000 | Core-7.6.10 | Copy | 1.00x (262ms) | 1.69x (443ms) | DbaClientX fastest |
| 250000 rows / batch 50000 / table copy | BatchSize=50000, RowCount=250000 | Core-7.6.10 | Copy | 1.00x (200ms) | 1.57x (313ms) | DbaClientX fastest |
| 1000000 rows / batch 5000 / table copy | BatchSize=5000, RowCount=1000000 | Core-7.6.10 | Copy | 1.00x (972ms) | 1.11x (1.07s) | DbaClientX fastest |
| 1000000 rows / batch 50000 / table copy | BatchSize=50000, RowCount=1000000 | Core-7.6.10 | Copy | 1.00x (725ms) | 1.15x (835ms) | DbaClientX fastest |
<!-- sqlserver-data-movement-copy-benchmark:end -->

## SQL Server CSV Export

<!-- sqlserver-csv-export-benchmark:start -->
| Scenario | Variables | Host | Operation | DbaClientXReader | dbatools | Result |
| --- | --- | --- | --- | ---: | ---: | --- |
| 100000 rows / CSV export | RowCount=100000 | Core-7.6.10 | Export | 2.14x (274ms) | 1.00x (128ms) | dbatools fastest |
| 1000000 rows / CSV export | RowCount=1000000 | Core-7.6.10 | Export | 1.12x (653ms) | 1.00x (584ms) | dbatools fastest |
<!-- sqlserver-csv-export-benchmark:end -->

## SQL Server CSV Import

<!-- sqlserver-csv-import-benchmark:start -->
| Scenario | Variables | Host | Operation | DbaClientX | dbatools | Result |
| --- | --- | --- | --- | ---: | ---: | --- |
| 100000 rows / Narrow CSV import | RowCount=100000, Shape=Narrow | Core-7.6.10 | Import | 1.00x (91ms) | 1.74x (158ms) | DbaClientX fastest |
| 100000 rows / Quoted CSV import | RowCount=100000, Shape=Quoted | Core-7.6.10 | Import | 1.00x (107ms) | 1.38x (147ms) | DbaClientX fastest |
| 100000 rows / Wide CSV import | RowCount=100000, Shape=Wide | Core-7.6.10 | Import | 1.00x (517ms) | 1.44x (744ms) | DbaClientX fastest |
| 750000 rows / Narrow CSV import | RowCount=750000, Shape=Narrow | Core-7.6.10 | Import | 1.00x (551ms) | 1.72x (949ms) | DbaClientX fastest |
| 750000 rows / Quoted CSV import | RowCount=750000, Shape=Quoted | Core-7.6.10 | Import | 1.00x (642ms) | 1.19x (762ms) | DbaClientX fastest |
| 750000 rows / Wide CSV import | RowCount=750000, Shape=Wide | Core-7.6.10 | Import | 1.00x (3.21s) | 1.47x (4.71s) | DbaClientX fastest |
<!-- sqlserver-csv-import-benchmark:end -->

## Office File Round Trip

<!-- office-file-roundtrip-benchmark:start -->
| Scenario | Variables | Host | Operation | DbaClientX | dbatools | Result |
| --- | --- | --- | --- | ---: | ---: | --- |
| 100000 rows / Csv | ColumnShape=Default, FileKind=Csv, RowCount=100000 | Core-7.6.10 | RoundTrip | 1.00x (657ms) | 4.25x (2.80s) | DbaClientX fastest |
| 100000 rows / Csv / Mapped columns | ColumnShape=Mapped, FileKind=Csv, RowCount=100000 | Core-7.6.10 | RoundTrip | 1.00x (241ms) | 1.05x (254ms) | DbaClientX fastest |
| 100000 rows / CsvGZip | ColumnShape=Default, FileKind=CsvGZip, RowCount=100000 | Core-7.6.10 | RoundTrip | 1.00x (690ms) | 4.10x (2.83s) | DbaClientX fastest |
| 100000 rows / CsvGZip / Mapped columns | ColumnShape=Mapped, FileKind=CsvGZip, RowCount=100000 | Core-7.6.10 | RoundTrip | 1.00x (265ms) | 1.03x (274ms) | DbaClientX fastest |
| 100000 rows / CsvTyped | ColumnShape=Default, FileKind=CsvTyped, RowCount=100000 | Core-7.6.10 | RoundTrip | 1.36x (362ms) | 1.00x (266ms) | dbatools fastest |
| 100000 rows / CsvTyped / Mapped columns | ColumnShape=Mapped, FileKind=CsvTyped, RowCount=100000 | Core-7.6.10 | RoundTrip | 1.00x (252ms) | 1.10x (277ms) | DbaClientX fastest |
| 100000 rows / CsvGZipTyped | ColumnShape=Default, FileKind=CsvGZipTyped, RowCount=100000 | Core-7.6.10 | RoundTrip | 1.40x (393ms) | 1.00x (282ms) | dbatools fastest |
| 100000 rows / CsvGZipTyped / Mapped columns | ColumnShape=Mapped, FileKind=CsvGZipTyped, RowCount=100000 | Core-7.6.10 | RoundTrip | 1.03x (284ms) | 1.00x (277ms) | dbatools fastest |
<!-- office-file-roundtrip-benchmark:end -->

Where dbatools leads:

- **CSV export** is bound by the CSV writer. With the SQL reader handed over
  unwrapped, PSWriteOffice 3.5.2 still trails `Export-DbaCsv` by about 9%
  on 1M rows, so this row moves with OfficeIMO.CSV releases.
- **Typed round trips with an auto-created destination** were measured when
  `Write-DbaXTableData -AutoCreateTable` created `nvarchar(max)` for text the
  reader reports without a length, while `Import-DbaCsv -DetectColumnTypes`
  scans the file and creates `varchar(8)`. Auto-created text columns are now
  sized from the data (`nvarchar(16)` here), which made a 100,000-row reader
  write about four times faster; these rows have not been re-measured yet.
  With the same existing destination (the Mapped rows) DbaClientX ties or leads.

The 25,000-row SQL Server to XLSX to SQL Server round trip
(`-FileKind ExcelReader -Engine DbaClientX,ImportExcel`) took 107 ms with
DbaClientX/PSWriteOffice against 2.89 s with ImportExcel 7.8.10 on the same run,
3.7% of ImportExcel's time. The earlier affinity-pinned comparison is documented
in the
[SQL Server benchmark notes](docs/sqlserver-benchmark-notes.md#dated-streaming-xlsx-round-trip-snapshot-2026-08-09).

## .NET Usage

### Query Data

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

### Handle Query Errors

A failed command throws `DbaQueryExecutionException`. `ProviderMessages` holds what the server reported: number, severity, state, line and text, plus detail, hint and position on PostgreSQL. `ProviderErrorKind` classifies the failure the same way across providers. Set `RedactProviderMessages = true` on the client to leave server messages out of exceptions that are logged. Subscribe to `ProviderMessageReceived` for informational messages such as SQL Server `PRINT` output.

### Stream Typed Rows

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

`DbaRecordMapper.Values()` maps each row to an `object?[]`, with `DBNull` replaced by `null`, for columnar consumers. Mappers must copy what they need, because the record is reused for the next row. The typed streams are available on .NET Standard 2.1, .NET 8 and later for SQL Server, PostgreSQL, MySQL, Oracle and SQLite; SQLite also has `QueryReadOnlyStreamAsync<T>` for a read-only stream of a database file and `QueryStreamWithConnectionStringAsync<T>` for other connection options. Canceling a SQLite stream interrupts the statement that is running.

`DbaRecordMapper.Bind<T>(schema)` resolves column ordinals once per result. It uses the same conversions and null handling as `For<T>()`, without checking every column name on every row. Bind before reading values, and bind again after `NextResult()` or any change to the column layout. The delegate retains column metadata and can be reused with independent readers that have that same layout. Use `For<T>()` when one delegate must automatically adapt to different layouts.

```csharp
Func<System.Data.IDataRecord, EventRow>? map = null;
var events = await sqlite.QueryAsListAsync(
    "monitoring.db", "SELECT Id, Zone, CreatedUtc FROM Events",
    row => map!(row),
    initialize: schema => map = DbaRecordMapper.Bind<EventRow>(schema));
```

### Bulk Insert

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

### Build Connection Strings

```csharp
var sqlServer = DBAClientX.SqlServer.BuildConnectionString("SQL1", "App", integratedSecurity: true, ssl: true);
var postgres = DBAClientX.PostgreSql.BuildConnectionString("localhost", "app", "user", "password", ssl: true);
var mysql = DBAClientX.MySql.BuildConnectionString("localhost", "app", "user", "password", ssl: true);
var sqlite = DBAClientX.SQLite.BuildConnectionString("app.db");
```

SQLite accepts ordinary filenames and `file:` URIs. Long Windows filenames use extended paths and the locking-capable `win32-longpath` VFS unless the caller selects a VFS. File URI authorities must be empty or exactly `localhost`; pass Windows network shares as ordinary UNC filenames. Explicit connection options take precedence over URI hints, and native options such as `immutable=1` are retained. Shared-memory URI targets stay in memory. Table-copy and backup guards resolve file and directory links, including aliases in parent directories, before changing a destination.

### Query Builder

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

### Paging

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

### Declared category order on SQLite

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

The [category-rank example](DbaClientX.Examples/CategoryValueRankExample.cs) reads an existing
`review_records(id INTEGER PRIMARY KEY, state TEXT)` table through the canonical SQLite client, opened read-only:

```sh
dotnet run --project DbaClientX.Examples --framework net8.0 -- valuerank existing-review.db
```

The examples project targets `net8.0` and `net10.0`; select either installed target explicitly. Pass its printed cursor
as the next argument to continue the same order. Null states are excluded from this keyset example. It creates no
database or schema.

### Qualify a SQL Server backup

The SQL Server provider creates dedicated checksummed full, differential and log backups, preflights pinned single-backup or ordered chain plans, restores to new database names with explicit file relocation, and runs full or physical-only CHECKDB. See the [SQL Server recovery example](DbaClientX.SqlServer/README.md#backup-and-restore-qualification) for the separate verification, restore and integrity steps, required permissions and cleanup responsibilities.

## Supported .NET Versions

| Component | Windows | Linux/macOS |
| --- | --- | --- |
| Provider libraries | .NET Framework 4.7.2, .NET 8.0, .NET 10.0 | .NET 8.0, .NET 10.0 |
| PowerShell binary modules | .NET Framework 4.7.2, .NET 8.0 | .NET 8.0 |
| Examples | .NET 8.0, .NET 10.0 | .NET 8.0, .NET 10.0 |
| Benchmarks | Current PowerShell host through PSPublishModule | Current PowerShell host through PSPublishModule |

## Repository Structure

| Path | Purpose |
| --- | --- |
| [`DbaClientX.Core`](DbaClientX.Core) | Shared base client, retry logic, query builder, connection validation, invoker abstractions |
| [`DbaClientX.Dbf`](DbaClientX.Dbf) | Forward-only DBF/xBase table and DBT/FPT memo reader without SQL providers |
| [`DbaClientX.SqlServer`](DbaClientX.SqlServer) | SQL Server provider |
| [`DbaClientX.PostgreSql`](DbaClientX.PostgreSql) | PostgreSQL provider |
| [`DbaClientX.MySql`](DbaClientX.MySql) | MySQL provider |
| [`DbaClientX.SQLite`](DbaClientX.SQLite) | SQLite provider |
| [`DbaClientX.Oracle`](DbaClientX.Oracle) | Oracle provider |
| [`DbaClientX.PowerShell`](DbaClientX.PowerShell) | DbaClientX binary cmdlets and PowerShell-facing helpers |
| [`FabricClientX.Core`](FabricClientX.Core) | Fabric REST transport and workspace/item contracts |
| [`FabricClientX.PowerBI`](FabricClientX.PowerBI) | Power BI semantic-model and refresh workflows |
| [`FabricClientX.OfficeIMO`](FabricClientX.OfficeIMO) | Optional OfficeIMO CSV to Warehouse/Power BI adapter |
| [`FabricClientX.PowerShell`](FabricClientX.PowerShell) | FabricClientX binary cmdlets |
| [`Module`](Module) | DbaClientX module manifest, tests, examples, and build script |
| [`Module-FabricClientX`](Module-FabricClientX) | FabricClientX module manifest, tests, documentation, and build script |
| [`DbaClientX.Examples`](DbaClientX.Examples) | C# usage examples |
| [`DbaClientX.Tests`](DbaClientX.Tests) | xUnit tests |
| [`Build`](Build) | Project release configuration |

## Examples

- PowerShell examples: [`Module/Examples`](Module/Examples)
- C# examples: [`DbaClientX.Examples`](DbaClientX.Examples)
- Benchmarks: [`Module/Examples/Benchmark.SqlServerDataMovement.ps1`](Module/Examples/Benchmark.SqlServerDataMovement.ps1), [`Module/Examples/Benchmark.SqlServerCsvExport.ps1`](Module/Examples/Benchmark.SqlServerCsvExport.ps1), [`Module/Examples/Benchmark.SqlServerCsvImport.ps1`](Module/Examples/Benchmark.SqlServerCsvImport.ps1), [`Module/Examples/Benchmark.OfficeFileRoundTrip.ps1`](Module/Examples/Benchmark.OfficeFileRoundTrip.ps1)
- Data movement guide: [`docs/data-movement.md`](docs/data-movement.md)
- SQL Server benchmark notes: [`docs/sqlserver-benchmark-notes.md`](docs/sqlserver-benchmark-notes.md)

Useful example files:

- [`Example.QuerySqlServer.ps1`](Module/Examples/Example.QuerySqlServer.ps1)
- [`Example.SqlServerDataMovement.ps1`](Module/Examples/Example.SqlServerDataMovement.ps1)
- [`Example.CsvRoundTrip.ps1`](Module/Examples/Example.CsvRoundTrip.ps1)
- [`Example.ExcelRoundTrip.ps1`](Module/Examples/Example.ExcelRoundTrip.ps1)
- [`Benchmark.SqlServerDataMovement.ps1`](Module/Examples/Benchmark.SqlServerDataMovement.ps1)
- [`Benchmark.SqlServerCsvExport.ps1`](Module/Examples/Benchmark.SqlServerCsvExport.ps1)
- [`Benchmark.SqlServerCsvImport.ps1`](Module/Examples/Benchmark.SqlServerCsvImport.ps1)
- [`Benchmark.OfficeFileRoundTrip.ps1`](Module/Examples/Benchmark.OfficeFileRoundTrip.ps1)
- [`Example.QueryPostgreSql.ps1`](Module/Examples/Example.QueryPostgreSql.ps1)
- [`Example.QueryMySql.ps1`](Module/Examples/Example.QueryMySql.ps1)
- [`Example.QueryOracle.ps1`](Module/Examples/Example.QueryOracle.ps1)
- [`Example.QuerySQLite.ps1`](Module/Examples/Example.QuerySQLite.ps1)
- [`BulkInsertExample.cs`](DbaClientX.Examples/BulkInsertExample.cs)
- [`TransactionExample.cs`](DbaClientX.Examples/TransactionExample.cs)
- [`ParameterizedQueryExample.cs`](DbaClientX.Examples/ParameterizedQueryExample.cs)

## Build and Test

```powershell
dotnet restore DbaClientX.sln
dotnet build DbaClientX.sln -c Release
dotnet test DbaClientX.sln -c Release --framework net8.0
```

PowerShell module tests:

```powershell
.\Module\DbaClientX.Tests.ps1
.\Module-FabricClientX\FabricClientX.Tests.ps1
```

Module package builds:

```powershell
.\Module\Build\Build-Module.ps1 -RunMode Build
.\Module-FabricClientX\Build\Build-Module.ps1 -RunMode Build
```

Regenerate command documentation and external help:

```powershell
.\Module\Build\Build-Module.ps1 -RunMode Documentation
.\Module-FabricClientX\Build\Build-Module.ps1 -RunMode Documentation
```

Documentation mode regenerates command Markdown and external help without running the package lanes, signing, publishing, or changing release versions. `Build` and `Publish` keep their coordinated package lanes.

## Release Packaging

Package publishing is intentionally manual in this repository because releases are signed locally with the USB key certificate.

The DbaClientX PowerShell module and its eight NuGet packages use one coordinated version. The FabricClientX PowerShell module and its three NuGet packages use a separate coordinated version.

Generate a package plan without changing versions:

```powershell
.\Build\Build-Project.ps1 -Plan $true
.\Build\Build-Project.ps1 -ConfigPath .\Build\fabricclientx.build.json -Plan $true
```

Build signed release candidates without publishing:

```powershell
pwsh.exe -NoLogo -NoProfile -File .\Module\Build\Build-Module.ps1 -RunMode Build
pwsh.exe -NoLogo -NoProfile -File .\Module-FabricClientX\Build\Build-Module.ps1 -RunMode Build
```

Publish the coordinated DbaClientX module and NuGet release:

```powershell
pwsh.exe -NoLogo -NoProfile -File .\Module\Build\Build-Module.ps1 -RunMode Publish
```

Publish FabricClientX separately:

```powershell
pwsh.exe -NoLogo -NoProfile -File .\Module-FabricClientX\Build\Build-Module.ps1 -RunMode Publish
```

Package build configuration lives in [`Build/project.build.json`](Build/project.build.json) and [`Build/fabricclientx.build.json`](Build/fabricclientx.build.json). Package artifacts are generated under `Artefacts/DbaClientX/ProjectBuild` and `Artefacts/FabricClientX/ProjectBuild`; coordinated release assets are staged under each module's `Artefacts/UploadReady` directory.

## Notes

- The solution enables nullable reference types and .NET analyzers via [`Directory.Build.props`](Directory.Build.props).
- SourceLink is enabled for provider projects for easier debugging into packages.
- SQL Server uses `Microsoft.Data.SqlClient`.
- PowerShell 7 package builds use a module-scoped AssemblyLoadContext so DbaClientX can coexist more safely with other modules that load overlapping assemblies.
- `Build/Build-Project.ps1` is for package-only plans and local builds. Version updates and publication must run through the matching module build so package and module versions cannot diverge.
