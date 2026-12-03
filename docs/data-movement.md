# DbaClientX data movement

Use this guide when a script or service needs to move rows into or between databases. DbaClientX handles provider connections, query execution, transactions, metadata, and bulk-copy commands, and it accepts tabular data from PowerShell objects, `DataTable`, `IDataReader`, CSV, and Excel workflows.

Pick the flow that matches the job:

- SQL Server staging tables for reports, inventories, or synchronization jobs.
- PSWriteOffice import/export jobs that read CSV, compressed CSV, or Excel into `DataTable` objects and bulk-write them to a database.
- Cross-provider scripts where the same PowerShell shape writes to SQL Server, PostgreSQL, MySQL, SQLite, or Oracle.
- Table-to-table migrations between provider connections, such as SQLite history stores moving into SQL Server.
- .NET services that should reference provider packages through DbaClientX instead of repeating provider-specific connection and bulk-copy code.

## Which command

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
| Stream database rows into Apache Arrow | Provider `QueryReaderAsync` plus OfficeIMO.Data.Arrow `ReadArrowBatchesAsync`, see the [.NET guide](dotnet-guide.md#stream-database-rows-into-officeimodataarrow) | DbaClientX owns the connection/reader lifetime; OfficeIMO owns Arrow conversion and managed/C stream export |

## Prove SQL Server Writes On A Workstation

Use `tempdb` first when validating a workstation or runner. The example creates a unique table, writes regular PowerShell objects through `Write-DbaXTableData`, verifies the row count, and drops the table.

```powershell
.\Module\Examples\Example.SqlServerDataMovement.ps1 -Server localhost -RowCount 100
```

For an installed module:

```powershell
Import-Module DbaClientX

$server = 'localhost'
$database = 'tempdb'
$table = 'dbo.DbaClientXSmoke'
$connectionString = "Server=$server;Database=$database;Encrypt=True;TrustServerCertificate=True;Integrated Security=True"

Invoke-DbaXNonQuery -Server $server -Database $database -TrustServerCertificate -Query @"
IF OBJECT_ID(N'$table', N'U') IS NOT NULL DROP TABLE $table;
CREATE TABLE $table
(
    Id int NOT NULL,
    DisplayName nvarchar(100) NOT NULL,
    Score decimal(18,2) NOT NULL,
    CreatedUtc datetime2 NOT NULL
);
"@

try {
    $rows = 1..100 | ForEach-Object {
        [pscustomobject]@{
            Id = $_
            DisplayName = "Row $_"
            Score = [decimal]($_ * 1.25)
            CreatedUtc = [datetime]::UtcNow
        }
    }

    $rows | Write-DbaXTableData `
        -Provider SqlServer `
        -ConnectionString $connectionString `
        -DestinationTable $table `
        -BatchSize 25 `
        -PassThru

    Invoke-DbaXQuery `
        -Server $server `
        -Database $database `
        -TrustServerCertificate `
        -Query "SELECT COUNT(*) AS [RowsLoaded] FROM $table;" `
        -ReturnType PSObject
}
finally {
    Invoke-DbaXNonQuery -Server $server -Database $database -TrustServerCertificate -Query "DROP TABLE IF EXISTS $table;"
}
```

## Move Rows From A File Into A Database

Prefer a real tabular input. `Write-DbaXTableData` accepts `DataTable`, `DataView`, `IDataReader`, `DataRow`, hashtables, and regular objects.

The file examples need PSWriteOffice 3.6.2 or later. Its CSV defaults keep dates, times, numbers and binary values exact, except that a zero-length binary value loads back as NULL; Excel keeps dates and times to the millisecond. [Write Table Data](powershell-guide.md#write-table-data) in the PowerShell guide lists what a CSV or Excel round trip keeps and when to pass `-NullValue '\N'`, `-EscapeCharacter` or `-QuoteCharacter`.

CSV and compressed CSV:

```powershell
Import-OfficeCsv .\Customers.csv -As DataTable |
    Write-DbaXTableData `
        -Provider SqlServer `
        -ConnectionString 'Server=sql01;Database=warehouse;Encrypt=True;TrustServerCertificate=True;Integrated Security=True' `
        -DestinationTable 'staging.Customers' `
        -AutoCreateTable `
        -BatchSize 5000

Import-OfficeCsv .\Customers.csv.gz -CompressionType GZip -As DataTable |
    Write-DbaXTableData `
        -Provider SqlServer `
        -ConnectionString 'Server=sql01;Database=warehouse;Encrypt=True;TrustServerCertificate=True;Integrated Security=True' `
        -DestinationTable 'staging.CustomersCompressed' `
        -AutoCreateTable `
        -BatchSize 5000
```

Excel:

```powershell
$reader = Import-OfficeExcel .\Customers.xlsx -As DataReader
try {
    Write-DbaXTableData `
        -Provider SqlServer `
        -ConnectionString 'Server=sql01;Database=warehouse;Encrypt=True;TrustServerCertificate=True;Integrated Security=True' `
        -DestinationTable 'staging.Customers' `
        -InputObject (, $reader) `
        -BatchSize 5000
} finally {
    $reader.Dispose()
}
```

If the upstream library is OfficeIMO or another .NET component, keep the reusable document/file-format work there, return `DataTable` or `IDataReader`, and let DbaClientX own the database write.

Run these when you want to prove the full SQL Server -> file -> SQL Server path:

```powershell
.\Module\Examples\Example.CsvRoundTrip.ps1 -Server localhost -Database tempdb -RowCount 100 -KeepArtifacts
.\Module\Examples\Example.ExcelRoundTrip.ps1 -Server localhost -Database tempdb -RowCount 100 -KeepArtifacts
```

Those examples export SQL Server rows to `.csv` or `.xlsx` files with PSWriteOffice, import the file back as a `DataTable`, bulk-write the data through DbaClientX, and fail if the exported, imported, written, source, and destination row counts do not match.

## Move Rows From A Database To A File

Read rows with DbaClientX, then let PSWriteOffice own the file format:

```powershell
$rows = Invoke-DbaXQuery `
    -Server 'sql01' `
    -Database 'warehouse' `
    -Query 'SELECT CustomerId, DisplayName, ModifiedUtc FROM dbo.Customers' `
    -ReturnType DataTable `
    -TrustServerCertificate

$rows | Export-OfficeCsv -Path .\Customers.csv
$rows | Export-OfficeCsv -Path .\Customers.csv.gz -CompressionType GZip
$rows | Export-OfficeExcel -Path .\Customers.xlsx -Sheet Customers
```

For the lowest-allocation path, pass one owned reader directly to the file writer and dispose it after the export:

```powershell
$reader = Invoke-DbaXQuery `
    -Server 'sql01' `
    -Database 'warehouse' `
    -Query 'SELECT CustomerId, DisplayName, ModifiedUtc FROM dbo.Customers' `
    -TrustServerCertificate `
    -AsDataReader `
    -ErrorAction Stop
try {
    Export-OfficeCsv -InputObject $reader -Path .\Customers.csv
} finally {
    $reader.Dispose()
}
```

Use `Export-OfficeExcel` instead of `Export-OfficeCsv` when the destination is XLSX; each export consumes its own fresh reader. `-AsDataReader` is query-only and mutually exclusive with `-Stream`, `-ReturnType`, and `-StoredProcedure`. It returns one live reader positioned before the first row; the caller owns disposal.

## Load A SQL Server Staging Table

Start with the default `Write-DbaXTableData` path, then add SQL Server options only when the destination table needs them:

```powershell
Write-DbaXTableData `
    -Provider SqlServer `
    -ConnectionString 'Server=sql01;Database=warehouse;Encrypt=True;TrustServerCertificate=True;Integrated Security=True' `
    -DestinationTable 'staging.Customers' `
    -InputObject $customerTable `
    -AutoCreateTable `
    -ColumnMap @{ CustomerName = 'DisplayName'; CustomerId = 'Id' } `
    -TableLock `
    -KeepIdentity `
    -KeepNulls `
    -NotifyAfter 5000 `
    -PassThru
```

Use these options for the matching SQL Server requirement:

| Requirement | Parameter |
| --- | --- |
| Create a missing schema/table from the incoming tabular shape | `-AutoCreateTable` |
| Rename source columns for the destination table | `-ColumnMap` |
| Take a bulk-update table lock during the load | `-TableLock` |
| Enforce constraints during the bulk copy | `-CheckConstraints` |
| Fire insert triggers during the bulk copy | `-FireTriggers` |
| Preserve incoming identity values | `-KeepIdentity` |
| Preserve incoming nulls instead of destination defaults | `-KeepNulls` |
| Report progress during longer imports | `-NotifyAfter` |

These switches are SQL Server-specific. Other providers reject them instead of silently ignoring them. `-AutoCreateTable` creates missing schemas and destination tables from the incoming `DataTable` or reader shape. Text columns without a declared length are sized from the data: `nvarchar(n)` with `n` the next power of two from 16 up to 4,000 above the longest value, and `nvarchar(max)` for longer values or when no value is present (readers are sampled from their first 1,000 rows). Tables it creates are marked with the `DbaClientX.AutoCreated` extended property, and a later write with `-AutoCreateTable`, or a streamed row longer than the sample, widens those columns instead of failing or truncating. Other existing tables are left unchanged. Text stays Unicode; `varchar` would silently replace characters outside the database code page in later rows.

PowerShell input conversion is intentionally small. `TimeSpan` values are preserved as scalar values, scalar pipeline input becomes a `Value` column, and a single enumerable input expands into rows. When a source format needs richer coercion, keep that logic in the owning file-format library and pass DbaClientX a shaped `DataTable`, `IDataReader`, or object stream.

## Write To Another Provider

The cmdlet stays the same; change the provider and connection string.

```powershell
$rows | Write-DbaXTableData `
    -Provider PostgreSql `
    -ConnectionString 'Host=localhost;Database=app;Username=user;Password=secret;SslMode=Require' `
    -DestinationTable 'public.import_customers' `
    -BatchSize 5000

$rows | Write-DbaXTableData `
    -Provider MySql `
    -ConnectionString 'Server=localhost;Database=app;User ID=user;Password=secret;SslMode=Required;AllowLoadLocalInfile=true' `
    -DestinationTable 'import_customers' `
    -BatchSize 5000

$rows | Write-DbaXTableData `
    -Provider SQLite `
    -ConnectionString 'Data Source=C:\Data\app.db' `
    -DestinationTable 'import_customers'

$rows | Write-DbaXTableData `
    -Provider Oracle `
    -ConnectionString 'User Id=app;Password=secret;Data Source=localhost/XEPDB1' `
    -DestinationTable 'IMPORT_CUSTOMERS' `
    -BatchSize 5000
```

Provider-specific behavior, package versions, connection validation, retry conventions, and bulk-write implementation belong in DbaClientX. Consumer scripts should only own source data selection, destination table naming, and credentials.

## Copy A Table Between Providers

Use `Copy-DbaXTableData` when both sides are database tables and DbaClientX should own the read, page, bulk-write, progress, and row-count verification loop. This is the friendly PowerShell surface over the reusable `DBAClientX.DataMovement.DbaTableCopyEngine` in `DbaClientX.Core`.

```powershell
Copy-DbaXTableData `
    -SourceProvider SQLite `
    -SourceConnectionString 'Data Source=C:\Data\history.db' `
    -SourceTable 'ProbeResults' `
    -DestinationProvider SqlServer `
    -DestinationConnectionString 'Server=sql01;Database=monitoring;Encrypt=True;TrustServerCertificate=True;Integrated Security=True' `
    -DestinationTable 'dbo.ProbeResults' `
    -OrderBy Id `
    -PageSize 10000 `
    -BatchSize 5000 `
    -TableLock `
    -ClearDestination `
    -PassThru
```

`-OrderBy` is required by default because paged migration should be deterministic. Use `-AllowUnordered` only for ad hoc copies where the provider's natural order is acceptable. `-ColumnMap` can rename columns while copying:

```powershell
Copy-DbaXTableData `
    -SourceProvider SqlServer `
    -SourceConnectionString $sourceConnectionString `
    -SourceTable 'staging.Users' `
    -DestinationProvider PostgreSql `
    -DestinationConnectionString $destinationConnectionString `
    -DestinationTable 'public.users' `
    -OrderBy UserId `
    -ColumnMap @{ UserId = 'id'; DisplayName = 'display_name' } `
    -PassThru
```

For a unique, non-null ascending key, `-UseKeysetPagination` avoids increasingly expensive offset reads. Add `-VerifyContent` to compare copied values, and `-CheckpointId` to commit a durable checkpoint with each page. Reuse that ID with `-Resume` after an interruption. `-MaxPageBytes` bounds the estimated payload of a keyset page; it does not bound all process memory. Content verification and checkpoints require keyset paging for every supplied table definition. Use `New-DbaXTableCopyDefinition -UseKeysetPagination` when copying a plan through `-Definition`.

`-NoVerify` skips destination row-count verification. The engine still counts source rows to bound the copy, and checks the source before `-ClearDestination` because that operation deletes destination rows. Check `VerificationRequested` alongside `Verified` in `-PassThru` output: `Verified` reports whether enabled checks passed, including the case where none were requested.

When providers differ in type affinity or destination schema, shape each page before the bulk write. Use this shape for SQLite to SQL Server history migrations where SQLite helper columns should be dropped, identity columns should be omitted, and numeric flags should become SQL Server `bit` values:

```powershell
Copy-DbaXTableData `
    -SourceProvider SQLite `
    -SourceConnectionString 'Data Source=C:\Data\monitoring.sqlite' `
    -SourceTable 'Monitoring_ProbeResults' `
    -DestinationProvider SqlServer `
    -DestinationConnectionString 'Server=sql01;Database=monitoring;Encrypt=True;TrustServerCertificate=True;Integrated Security=True' `
    -DestinationTable 'dbo.Monitoring_ProbeResults' `
    -OrderBy ResultId `
    -ExcludeColumn '__MigrationRowId' `
    -ColumnMap @{ DisplayName = 'ProbeDisplayName' } `
    -BooleanColumn IsMaintenance `
    -Int32Column ProbeType, StatusId, LatencyMs, DurationMs `
    -BatchSize 5000 `
    -PassThru
```

Some operational stores have lookup or "latest state" tables where repeated source rows should collapse to one effective row per key before moving into the destination. Use source deduplication for that shape:

```powershell
Copy-DbaXTableData `
    -SourceProvider SQLite `
    -SourceConnectionString 'Data Source=C:\Data\monitoring.sqlite' `
    -SourceTable 'Monitoring_ProbeIndex' `
    -DestinationProvider SqlServer `
    -DestinationConnectionString 'Server=sql01;Database=monitoring;Encrypt=True;TrustServerCertificate=True;Integrated Security=True' `
    -DestinationTable 'dbo.Monitoring_ProbeIndex' `
    -OrderBy ProbeName `
    -DeduplicateSourceBy ProbeName `
    -DeduplicateSourceOrderBy LastCompletedUtcMs `
    -DeduplicateSourceCaseInsensitive `
    -TreatMissingTablesAsEmpty `
    -PassThru
```

`-DeduplicateSourceBy` partitions the source rows by key, `-DeduplicateSourceOrderBy` picks the winning row for each key using descending order, and `-DeduplicateSourceCaseInsensitive` uses lowercase keys for providers that should merge values such as `Server1` and `server1`. `-TreatMissingTablesAsEmpty` is useful when migrating stores across schema versions where older source databases may not contain every current table.

The .NET API exposes the same behavior through `DbaTableCopyDefinition.ColumnMappings`, `ExcludedColumns`, `ColumnTypeConversions`, and `SourceOptions`. PowerShell maps the friendly `-ExcludeColumn`, `-BooleanColumn`, `-Int32Column`, `-Int64Column`, `-DecimalColumn`, `-StringColumn`, `-DateTimeColumn`, and source-deduplication parameters into that definition.

The cmdlet supports SQL Server, PostgreSQL, MySQL, SQLite, and Oracle as source or destination providers. SQL Server destinations also support `-TableLock`, `-CheckConstraints`, `-FireTriggers`, `-KeepIdentity`, and `-KeepNulls`. SQLite destination connection strings are normalized with pooling disabled for short-lived file copy workflows.

For local proof without SQL Server, run:

```powershell
.\Module\Examples\Example.CopyTableData.ps1 -RowCount 100
```

For the SQLite to SQL Server migration shape used by tools such as TestimoX:

```powershell
.\Module\Examples\Example.CopyTableData.ps1 -CopyToSqlServer -Server localhost -Database tempdb -RowCount 1000
```

In .NET code, pass the copy loop to `DbaTableCopyEngine` with provider-backed implementations of `IDbaTableCopySource` and `IDbaTableCopyDestination`. Consumer projects provide their schema and table list; the engine pages, writes, verifies, and reports the movement.

For multi-table migrations, use `DbaTableCopyPlanner` to turn metadata into reusable definitions instead of rebuilding the same mapping/exclusion logic in each consumer:

```csharp
using DBAClientX.DataMovement;

var plan = DbaTableCopyPlanner.BuildPlan(
    sourceTables,
    sourceColumns,
    sourceIndexes,
    destinationColumns,
    new DbaTableCopyPlanOptions
    {
        DestinationSchema = "dbo",
        ExcludeDestinationIdentityColumns = true,
        ExcludedColumns = new[] { "__MigrationRowId", "__MigrationRank" },
        ColumnMappings = new Dictionary<string, string>
        {
            ["DisplayName"] = "ProbeDisplayName"
        },
        ColumnTypeConversions = new Dictionary<string, DbaTableCopyColumnType>
        {
            ["IsMaintenance"] = DbaTableCopyColumnType.Boolean
        },
        TableSourceOptions = new Dictionary<string, DbaTableCopySourceOptions>
        {
            ["ProbeIndex"] = new DbaTableCopySourceOptions(
                DeduplicateByColumns: new[] { "ProbeName" },
                DeduplicateOrderByColumns: new[] { "LastCompletedUtcMs" },
                DeduplicateCaseInsensitive: true)
        }
    });

if (plan.HasWarnings)
{
    // Decide whether missing destination columns or missing order columns are acceptable.
}

var result = await new DbaTableCopyEngine().CopyAsync(
    sourceAdapter,
    destinationAdapter,
    plan.Definitions,
    new DbaTableCopyOptions
    {
        PageSize = 10000,
        BatchSize = 5000,
        ClearDestination = true
    },
    cancellationToken);
```

The planner is intentionally metadata-driven, not domain-driven. It can infer order columns from primary keys, omit generated/rowversion columns, omit destination identity columns when requested, match destination columns, and apply per-table mappings, exclusions, and conversions. Consumers such as TestimoX should still own their table order and domain schema rules.

When `DbaTableCopyOptions.ClearDestination` is enabled for a multi-table plan, DbaClientX clears destination tables in reverse definition order before copying rows in the declared order. That lets domain tools list parent tables before child/detail tables for natural copy order while still deleting dependent destination rows first.

For provider-backed .NET copies, reference `DBAClientX.Core` plus only the provider packages you need. The runner and neutral contracts live in Core, while concrete adapters live in provider packages such as `DBAClientX.SQLite` and `DBAClientX.SqlServer`:

```csharp
var runner = new DbaProviderTableCopyRunner(
    source => source.Provider switch
    {
        DbaTableCopyProvider.SQLite => new SQLiteTableCopyAdapter(source),
        _ => throw new NotSupportedException($"Source provider '{source.Provider}' is not enabled.")
    },
    destination => destination.Provider switch
    {
        DbaTableCopyProvider.SqlServer => new SqlServerTableCopyAdapter(
            destination,
            new SqlServerBulkInsertOptions
            {
                BulkCopyOptions = Microsoft.Data.SqlClient.SqlBulkCopyOptions.TableLock
            }),
        _ => throw new NotSupportedException($"Destination provider '{destination.Provider}' is not enabled.")
    });

var result = await runner.CopyAsync(new DbaProviderTableCopyRequest
{
    Source = new DbaProviderTableCopyAdapterOptions
    {
        Provider = DbaTableCopyProvider.SQLite,
        ConnectionString = "Data Source=C:\\Data\\monitoring.sqlite",
        TreatMissingTablesAsEmpty = true
    },
    Destination = new DbaProviderTableCopyAdapterOptions
    {
        Provider = DbaTableCopyProvider.SqlServer,
        ConnectionString = "Server=sql01;Database=monitoring;Encrypt=True;TrustServerCertificate=True;Integrated Security=True",
        TreatMissingTablesAsEmpty = true
    },
    Definitions = plan.Definitions,
    Options = new DbaTableCopyOptions
    {
        PageSize = 10000,
        BatchSize = 5000
    }
}, cancellationToken);
```

The provider runner is intentionally factory-based: there is no required all-provider data-movement package. Applications reference only the provider adapters they compile in. PowerShell's `Copy-DbaXTableData` references all provider packages because the module intentionally offers all provider choices, but application services such as TestimoX can compile only SQLite and SQL Server.

By default, the provider runner refuses a same-provider copy when the normalized source and destination database identity and table name are the same. This prevents accidental self-copy loops or destructive clears during migration work. In rare advanced scenarios, set `DbaProviderTableCopyRequest.AllowSameProviderTableCopy = true`; in PowerShell, use `-AllowSameTableCopy`.

PowerShell can also run prepared definitions directly:

```powershell
$columnMap = [System.Collections.Generic.Dictionary[string,string]]::new()
$columnMap['DisplayName'] = 'ProbeDisplayName'

$typeConversions = [System.Collections.Generic.Dictionary[string,DBAClientX.DataMovement.DbaTableCopyColumnType]]::new()
$typeConversions['IsMaintenance'] = [DBAClientX.DataMovement.DbaTableCopyColumnType]::Boolean

$probeIndexSourceOptions = [DBAClientX.DataMovement.DbaTableCopySourceOptions]::new(
    [string[]] @('ProbeName'),
    [string[]] @('LastCompletedUtcMs'),
    $true)

$definitions = @(
    [DBAClientX.DataMovement.DbaTableCopyDefinition]::new(
        'main.ProbeResults',
        'dbo.ProbeResults',
        [string[]] @('ResultId'),
        'ProbeResults',
        $columnMap,
        [string[]] @('__MigrationRowId', '__MigrationRank'),
        $typeConversions)
    [DBAClientX.DataMovement.DbaTableCopyDefinition]::new(
        'main.ProbeIndex',
        'dbo.ProbeIndex',
        [string[]] @('ProbeName'),
        'ProbeIndex',
        $null,
        $null,
        $null,
        $probeIndexSourceOptions)
)

Copy-DbaXTableData `
    -SourceProvider SQLite `
    -SourceConnectionString 'Data Source=C:\Data\monitoring.sqlite' `
    -DestinationProvider SqlServer `
    -DestinationConnectionString 'Server=sql01;Database=monitoring;Encrypt=True;TrustServerCertificate=True;Integrated Security=True' `
    -Definition $definitions `
    -BatchSize 5000 `
    -TableLock `
    -PassThru
```

## Benchmark SQL Server Imports

Use the benchmark example for repeatable local SQL Server import evidence. The example is a thin wrapper over the PSPublishModule benchmark suite.

```powershell
Install-Module PSPublishModule -MinimumVersion 3.0.64 -Scope CurrentUser

.\Module\Examples\Benchmark.SqlServerDataMovement.ps1 `
    -Server localhost `
    -Database tempdb `
    -RowCount 1000, 5000, 20000, 100000 `
    -BatchSize 5000 `
    -InputKind DataTable, DataReader, PSCustomObject, Class `
    -Iterations 3
```

The wrapper imports the installed `DbaClientX` module unless you pass `-ModulePath` or set `$env:DBACLIENTX_BENCHMARK_MODULE_PATH` / `$env:DBACLIENTX_DEVELOPMENT_PATH` for a local source build.

The write suite benchmarks `Write-DbaXTableData` across `DataTable`, `PSCustomObject`, and typed class input shapes. If optional comparison commands are already installed, it adds dbatools `Write-DbaDbTableData` and SqlServer `Write-SqlTableData` lanes. The dbatools `DataTable` lane passes a direct value to `-InputObject`, matching dbatools' documented SqlBulkCopy fast path and avoiding the slower piped `DataRow` path. `Copy-DbaDbTableData` is intentionally not part of this matrix because it measures SQL table-to-table streaming rather than client-side object/DataTable import. Otherwise those lanes are skipped by the shared runner instead of being treated as failures.

The read suite seeds an isolated SQL Server table outside the measured operation and compares DbaClientX `Invoke-DbaXQuery` with dbatools `Invoke-DbaQuery` when dbatools is available. By default it reads every row as full-result `DataTable` and PowerShell-object output; pass `-ReadShape DataSetAll` to include a `DataSet` materialization lane for local diagnosis. Successful read and write lanes verify row count plus simple data integrity (`Id` min/max/sum and `Score` sum) before their isolated tables are dropped.

Use `-Plan` to inspect the resolved benchmark matrix without creating SQL Server tables:

```powershell
.\Module\Examples\Benchmark.SqlServerDataMovement.ps1 -Plan
```

Interpret the numbers as local evidence, not a universal ranking. SQL Server version, disk, network, TLS, table indexes, triggers, recovery model, batch size, and client runtime can dominate the result.

The README includes benchmark blocks that the suite can refresh with normalized comparison tables. JSON, CSV, and Markdown artifacts are written under `Ignore\Benchmarks\SqlServerDataMovement\Write` and `Ignore\Benchmarks\SqlServerDataMovement\Read`.

The top-level README keeps the broader comparison map: SQL Server bulk import/export, dbatools CSV round trips, compressed CSV, FastBCP-style export-only lanes, raw parser parity in OfficeIMO.CSV, Excel round trips through PSWriteOffice, parallel CSV-to-SQL import, and direct cloud/object-storage output.

## Benchmark File And Database Round Trips

Use the office file benchmark when the question is not only "how fast is bulk copy?" but "how fast is the whole SQL -> CSV/Excel -> SQL workflow?"

```powershell
.\Module\Examples\Benchmark.OfficeFileRoundTrip.ps1 `
    -Server localhost `
    -Database tempdb `
    -RowCount 100000 `
    -FileKind Csv,CsvGZip `
    -Engine DbaClientX,dbatools `
    -Iterations 3
```

That matrix compares DbaClientX + PSWriteOffice against dbatools `Export-DbaCsv` and `Import-DbaCsv` for plain and compressed CSV. Excel lanes use DbaClientX + PSWriteOffice. Raw parser microbenchmarks against Dataplat/dbatools, Sep, Sylvan, CsvHelper, and LumenWorks are tracked in OfficeIMO.CSV; the DbaClientX benchmark stays focused on database/file round-trip behavior.

For equivalent end-to-end comparisons, add `NativePowerShell` to the plain CSV
lane or `ImportExcel` to the `ExcelReader` lane. Use `-ProcessorAffinity` and
`-ProcessPriority` to keep heterogeneous CPU domains from changing the result
between runs; the applied values are written to benchmark metadata. Parallel
CSV export remains a separate opt-in lane because partitioning overhead can
make it slower than one streaming reader at moderate row counts.
