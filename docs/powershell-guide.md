# DbaClientX PowerShell guide

Longer PowerShell examples and the details behind them. Every command also has its own help page in [Module/Docs](../Module/Docs/Readme.md).

## Filter and read SQLite databases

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

## Azure Tables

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

## Build SQL

```powershell
New-DbaXQuery -TableName 'dbo.Users' -Limit 50 -Compile
```

## Discover Metadata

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

## Write Table Data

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

## Use Transactions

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

An error that a cmdlet in the block reports stops the block and rolls the transaction back, because the block runs with `$ErrorActionPreference = 'Stop'`. To let one cmdlet fail without undoing the rest, give it its own `-ErrorAction` or catch its error inside the block.

Errors from functions of script modules and exit codes of programs do not stop the block. Call such functions with `-ErrorAction Stop`; after a program, check `$LASTEXITCODE` and throw.

After a failed SQL statement PostgreSQL discards the whole transaction, even when the block catches the error, unless the script uses a savepoint. A statement such as INSERT OR ROLLBACK undoes the SQLite transaction itself when it fails, even when the block catches the error.
