# DbaClientX

Query, stream and move data in SQL Server, PostgreSQL, MySQL, Oracle, SQLite and Azure Tables from PowerShell and .NET.

[![PowerShell Gallery version](https://img.shields.io/powershellgallery/v/DbaClientX.svg)](https://www.powershellgallery.com/packages/DbaClientX)
[![PowerShell Gallery preview](https://img.shields.io/powershellgallery/v/DbaClientX.svg?label=powershell%20gallery%20preview&colorB=yellow&include_prereleases)](https://www.powershellgallery.com/packages/DbaClientX)
[![PowerShell Gallery platforms](https://img.shields.io/powershellgallery/p/DbaClientX.svg)](https://www.powershellgallery.com/packages/DbaClientX)
[![PowerShell Gallery downloads](https://img.shields.io/powershellgallery/dt/DbaClientX.svg)](https://www.powershellgallery.com/packages/DbaClientX)
[![Test .NET](https://github.com/EvotecIT/DbaClientX/actions/workflows/test-dotnet.yml/badge.svg)](https://github.com/EvotecIT/DbaClientX/actions/workflows/test-dotnet.yml)
[![Test PowerShell](https://github.com/EvotecIT/DbaClientX/actions/workflows/test-powershell.yml/badge.svg)](https://github.com/EvotecIT/DbaClientX/actions/workflows/test-powershell.yml)
[![license](https://img.shields.io/github/license/EvotecIT/DbaClientX.svg)](https://github.com/EvotecIT/DbaClientX)

[![DBAClientX.Core](https://img.shields.io/nuget/v/DBAClientX.Core?label=DBAClientX.Core)](https://www.nuget.org/packages/DBAClientX.Core)
[![DBAClientX.SqlServer](https://img.shields.io/nuget/v/DBAClientX.SqlServer?label=SQL%20Server)](https://www.nuget.org/packages/DBAClientX.SqlServer)
[![DBAClientX.PostgreSql](https://img.shields.io/nuget/v/DBAClientX.PostgreSql?label=PostgreSQL)](https://www.nuget.org/packages/DBAClientX.PostgreSql)
[![DBAClientX.MySql](https://img.shields.io/nuget/v/DBAClientX.MySql?label=MySQL)](https://www.nuget.org/packages/DBAClientX.MySql)
[![DBAClientX.SQLite](https://img.shields.io/nuget/v/DBAClientX.SQLite?label=SQLite)](https://www.nuget.org/packages/DBAClientX.SQLite)
[![DBAClientX.Oracle](https://img.shields.io/nuget/v/DBAClientX.Oracle?label=Oracle)](https://www.nuget.org/packages/DBAClientX.Oracle)
[![DbaClientX.AzureTables](https://img.shields.io/nuget/v/DbaClientX.AzureTables?label=Azure%20Tables)](https://www.nuget.org/packages/DbaClientX.AzureTables)
[![DBAClientX.Dbf](https://img.shields.io/nuget/v/DBAClientX.Dbf?label=DBF)](https://www.nuget.org/packages/DBAClientX.Dbf)

[![Blog](https://img.shields.io/badge/Blog-evotec.xyz-2A6496.svg)](https://evotec.xyz/hub)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-pklys-0077B5.svg?logo=LinkedIn)](https://www.linkedin.com/in/pklys)
[![Discord](https://img.shields.io/discord/508328927853281280?style=flat-square&label=discord%20chat)](https://evo.yt/discord)

## Why DbaClientX

- **One module for six data stores.** The same commands and the same .NET API shape for SQL Server, PostgreSQL, MySQL, Oracle, SQLite and Azure Tables.
- **Fast data movement.** Provider-native bulk writes, streaming reads and table copies between providers, usually ahead of dbatools in the [benchmarks](#performance) below.
- **Errors you can read.** Failures show what the server reported, the way SQL Server Management Studio, psql and the mysql client show it, with a recommendation when the failure is a known one.
- **Light to load.** No SMO dependency. Runs on Windows PowerShell 5.1 and PowerShell 7.6 or later on Windows, Linux and macOS, and loads next to dbatools, PSPublishModule and PSWriteOffice. On Windows PowerShell 5.1, import DbaClientX before dbatools to use the Azure Tables and PostgreSQL commands ([details](docs/coming-from-dbatools.md#using-both-modules)).
- **Safe SQL Server operations.** Backups never overwrite a file, restores never replace a database, and changes honor `-WhatIf` and `-Confirm`.

Coming from dbatools? [Coming from dbatools](docs/coming-from-dbatools.md) maps the parameters and commands.

## Install

```powershell
Install-Module DbaClientX -Scope CurrentUser
```

For .NET, add the core package and the providers you need:

```powershell
dotnet add package DBAClientX.SqlServer
dotnet add package DBAClientX.PostgreSql
```

`DBAClientX.MySql`, `DBAClientX.SQLite`, `DBAClientX.Oracle` and `DbaClientX.AzureTables` follow the same pattern. Each provider package brings `DBAClientX.Core` with it.

## PowerShell in five minutes

### Query a server

```powershell
Invoke-DbaXQuery -Server 'sql01' -Database 'App' -Query 'SELECT TOP (10) * FROM dbo.Users'
Invoke-DbaXQuery -Server 'sql01' -Query 'SELECT COUNT(*) FROM sys.databases' -As SingleValue
```

Connect once and pass the connection to the SQL Server query, management, monitoring and backup commands. `-AccessToken` signs in with Microsoft Entra ID:

```powershell
$sql = New-DbaXConnection -Server 'sql01' -Database 'App' -SqlCredential (Get-Credential) -TrustServerCertificate
Invoke-DbaXQuery -Server $sql -Query 'SELECT name FROM sys.tables'
Test-DbaXConnection -Server $sql -Detailed
```

### Run scripts across servers

Scripts are split on `GO` the way SQL Server Management Studio does, and every batch runs on the same connection, so temp tables and `SET` options carry over. Servers can come from the parameter or the pipeline, and `-Stream` writes rows as they are read:

```powershell
'sql01', 'sql02' | Invoke-DbaXQuery -Database 'App' -InputFile '.\Reports\Sessions.sql' -AppendServerInstance
```

### Read errors and server messages

```text
Invoke-DbaXQuery: Msg 137, Level 15, State 2, Line 2
Must declare the scalar variable "@@version2".
  Recommendation: Declare the variable in the statement or supply a matching query parameter.
```

SQL Server `PRINT` output, low-severity `RAISERROR` messages and PostgreSQL notices go to the verbose stream, so add `-Verbose` to see them. Server messages can name objects and include data values, for example a duplicate key. To keep them out of error records that end up in shared logs, set `$DbaXRedactProviderMessages = $true`; the error code, SQLSTATE and category are still reported.

### Look after SQL Server

```powershell
# Back up to new, verified files, restore as a new database and run CHECKDB on it.
Backup-DbaXDatabase -SqlInstance 'sql01' -Database 'App' -Path 'D:\Backups' -CopyOnly |
    Restore-DbaXDatabase -DatabaseName 'App_Verify' -DestinationDirectory 'D:\Data' |
    Test-DbaXDatabaseIntegrity

# Start an Agent job and wait for its outcome.
Start-DbaXAgentJob -Server 'sql01' -Name 'Nightly ETL' -Wait

# Who can sign in, and what can they do?
'sql01', 'sql02' | Get-DbaXLogin | Where-Object { $_.IsDisabled -and $_.Type -eq 'S' }
Get-DbaXPermission -Server 'sql01' -Database 'App' -Principal 'app_reader'

# Find a procedure or column, and check waits, backup and CHECKDB freshness.
Get-DbaXMetadata -Server 'sql01' -Database 'App' -Type Routine -Pattern 'invoice'
Get-DbaXSqlServerMonitoring -Server 'sql01' -Scope WaitStatistics, BackupFreshness, CheckDbFreshness
```

Restores always create a new database and never use `REPLACE`. `Test-DbaXBackup` runs `RESTORE VERIFYONLY` on existing files.

### Query the other providers

```powershell
Invoke-DbaXPostgreSql -Server 'pg01' -Database 'app' -Query 'select * from users limit 10' -Credential $Credential
Invoke-DbaXMySql -Server 'mysql01' -Database 'app' -Query 'select * from users limit 10' -Credential $Credential
Invoke-DbaXOracle -Server 'ora01' -Database 'service' -Query 'select * from users fetch first 10 rows only' -Credential $Credential
Invoke-DbaXSQLite -Database '.\app.db' -Query 'select * from users where role = @Role' -Parameters @{ Role = 'Admin' }
Get-DbaXAzureTableEntity -ConnectionString $connectionString -TableName Reports -Filter "PartitionKey eq 'daily'"
```

### Move data

```powershell
# Objects, DataTables or readers into any provider.
$rows | Write-DbaXTableData -Provider SqlServer -ConnectionString $target -DestinationTable 'dbo.ImportUsers' -AutoCreateTable

# A table from one provider to another, in pages.
Copy-DbaXTableData `
    -SourceProvider SQLite -SourceConnectionString 'Data Source=C:\Data\history.db' -SourceTable 'ProbeResults' `
    -DestinationProvider SqlServer -DestinationConnectionString $target -DestinationTable 'dbo.ProbeResults' `
    -OrderBy Id -PassThru

# CSV or Excel straight into SQL Server, streamed through PSWriteOffice.
$reader = Import-OfficeCsv .\Users.csv -As DataReader -InferSchema
try {
    Write-DbaXTableData -Provider SqlServer -ConnectionString $target -DestinationTable 'dbo.ImportUsers' -InputObject (, $reader) -AutoCreateTable
} finally {
    $reader.Dispose()
}
```

`New-DbaXTableCopyPlan` shows what a copy will do before it runs. [Data movement](docs/data-movement.md) covers files, staging tables, copies between providers and how values survive a CSV or Excel round trip.

## .NET in five minutes

```csharp
using DBAClientX;
using DBAClientX.Mapping;

using var sqlServer = new SqlServer();
var connectionString = SqlServer.BuildConnectionString("sql01", "App", integratedSecurity: true, ssl: true);

// Stream typed rows without building a DataTable.
await foreach (var user in sqlServer.QueryStreamAsync(connectionString, "SELECT Id, Name FROM dbo.Users", DbaRecordMapper.For<UserRow>()))
{
    Console.WriteLine($"{user.Id} {user.Name}");
}

public sealed class UserRow
{
    public int Id { get; set; }
    public string Name { get; set; } = "";
}
```

A failed query, scalar or non-query call throws `DbaQueryExecutionException`; streams such as the one above throw the provider's own exception, for example `SqlException`. `DbaQueryExecutionException.ProviderMessages` hold what the server reported (number, severity, state, line and text, plus detail, hint and position on PostgreSQL) and `ProviderErrorKind` classifies the failure the same way on every provider. Set `RedactProviderMessages = true` on the client to leave server messages out of those exceptions (stream exceptions are not changed), and subscribe to `ProviderMessageReceived` for informational messages such as `PRINT` output.

The [.NET guide](docs/dotnet-guide.md) covers buffered and streamed queries, bulk inserts, connection strings, the query builder, keyset paging and Apache Arrow export. Each provider package has its own README with provider-specific features.

## Supported providers

| Provider | NuGet package | Query cmdlets | Bulk write | Transactions |
| --- | --- | --- | --- | --- |
| SQL Server | [DBAClientX.SqlServer](https://www.nuget.org/packages/DBAClientX.SqlServer) | `Invoke-DbaXQuery`, `Invoke-DbaXNonQuery`, `Invoke-DbaXStoredProcedure` | `Write-DbaXTableData -Provider SqlServer` | `Invoke-DbaXTransaction` |
| PostgreSQL | [DBAClientX.PostgreSql](https://www.nuget.org/packages/DBAClientX.PostgreSql) | `Invoke-DbaXPostgreSql`, `Invoke-DbaXPostgreSqlNonQuery`, `Invoke-DbaXPostgreSqlScalar` | `Write-DbaXTableData -Provider PostgreSql` | `Invoke-DbaXPostgreSqlTransaction` |
| MySQL | [DBAClientX.MySql](https://www.nuget.org/packages/DBAClientX.MySql) | `Invoke-DbaXMySql`, `Invoke-DbaXMySqlNonQuery`, `Invoke-DbaXMySqlScalar` | `Write-DbaXTableData -Provider MySql` | `Invoke-DbaXMySqlTransaction` |
| Oracle | [DBAClientX.Oracle](https://www.nuget.org/packages/DBAClientX.Oracle) | `Invoke-DbaXOracle`, `Invoke-DbaXOracleNonQuery`, `Invoke-DbaXOracleScalar` | `Write-DbaXTableData -Provider Oracle` | `Invoke-DbaXOracleTransaction` |
| SQLite | [DBAClientX.SQLite](https://www.nuget.org/packages/DBAClientX.SQLite) | `Invoke-DbaXSQLite`, `Invoke-DbaXSQLiteNonQuery`, `Invoke-DbaXSQLiteScalar` | `Write-DbaXTableData -Provider SQLite` | `Invoke-DbaXSQLiteTransaction` |
| Azure Storage Tables and Cosmos DB Table API | [DbaClientX.AzureTables](https://www.nuget.org/packages/DbaClientX.AzureTables) | `Get-DbaXAzureTableEntity` | `Write-DbaXAzureTableEntity` | Same-partition batches |

Each package has its own README with examples, shown on nuget.org:
[Core](DbaClientX.Core), [SQL Server](DbaClientX.SqlServer), [PostgreSQL](DbaClientX.PostgreSql),
[MySQL](DbaClientX.MySql), [Oracle](DbaClientX.Oracle), [SQLite](DbaClientX.SQLite),
[Azure Tables](DbaClientX.AzureTables) and [DBF](DbaClientX.Dbf). `DBAClientX.Dbf` reads DBF and xBase files with
their memo files and has no SQL provider. The [module README](Module/README.MD) collects longer PowerShell recipes.

## All commands

Every command has a help page with its parameters and examples, also available through `Get-Help`.

| Task | Commands |
| --- | --- |
| Connect and check | [`New-DbaXConnection`](Module/Docs/New-DbaXConnection.md), [`New-DbaXConnectionString`](Module/Docs/New-DbaXConnectionString.md), [`Test-DbaXConnection`](Module/Docs/Test-DbaXConnection.md), [`Get-DbaXProviderCapability`](Module/Docs/Get-DbaXProviderCapability.md) |
| Query SQL Server | [`Invoke-DbaXQuery`](Module/Docs/Invoke-DbaXQuery.md), [`Invoke-DbaXNonQuery`](Module/Docs/Invoke-DbaXNonQuery.md), [`Invoke-DbaXTransaction`](Module/Docs/Invoke-DbaXTransaction.md) |
| Query any relational provider | [`Invoke-DbaXQueryStream`](Module/Docs/Invoke-DbaXQueryStream.md), [`Invoke-DbaXStoredProcedure`](Module/Docs/Invoke-DbaXStoredProcedure.md) |
| Query PostgreSQL | [`Invoke-DbaXPostgreSql`](Module/Docs/Invoke-DbaXPostgreSql.md), [`Invoke-DbaXPostgreSqlNonQuery`](Module/Docs/Invoke-DbaXPostgreSqlNonQuery.md), [`Invoke-DbaXPostgreSqlScalar`](Module/Docs/Invoke-DbaXPostgreSqlScalar.md), [`Invoke-DbaXPostgreSqlTransaction`](Module/Docs/Invoke-DbaXPostgreSqlTransaction.md) |
| Query MySQL | [`Invoke-DbaXMySql`](Module/Docs/Invoke-DbaXMySql.md), [`Invoke-DbaXMySqlNonQuery`](Module/Docs/Invoke-DbaXMySqlNonQuery.md), [`Invoke-DbaXMySqlScalar`](Module/Docs/Invoke-DbaXMySqlScalar.md), [`Invoke-DbaXMySqlTransaction`](Module/Docs/Invoke-DbaXMySqlTransaction.md) |
| Query Oracle | [`Invoke-DbaXOracle`](Module/Docs/Invoke-DbaXOracle.md), [`Invoke-DbaXOracleNonQuery`](Module/Docs/Invoke-DbaXOracleNonQuery.md), [`Invoke-DbaXOracleScalar`](Module/Docs/Invoke-DbaXOracleScalar.md), [`Invoke-DbaXOracleTransaction`](Module/Docs/Invoke-DbaXOracleTransaction.md) |
| Query SQLite | [`Invoke-DbaXSQLite`](Module/Docs/Invoke-DbaXSQLite.md), [`Invoke-DbaXSQLiteNonQuery`](Module/Docs/Invoke-DbaXSQLiteNonQuery.md), [`Invoke-DbaXSQLiteScalar`](Module/Docs/Invoke-DbaXSQLiteScalar.md), [`Invoke-DbaXSQLiteTransaction`](Module/Docs/Invoke-DbaXSQLiteTransaction.md) |
| Build SQL and parameters | [`New-DbaXQuery`](Module/Docs/New-DbaXQuery.md), [`ConvertTo-DbaXParameterMap`](Module/Docs/ConvertTo-DbaXParameterMap.md) |
| Explore schemas | [`Get-DbaXMetadata`](Module/Docs/Get-DbaXMetadata.md), [`Get-DbaXSqlServerManagement`](Module/Docs/Get-DbaXSqlServerManagement.md) |
| Back up, restore and check | [`Backup-DbaXDatabase`](Module/Docs/Backup-DbaXDatabase.md), [`Test-DbaXBackup`](Module/Docs/Test-DbaXBackup.md), [`Restore-DbaXDatabase`](Module/Docs/Restore-DbaXDatabase.md), [`Test-DbaXDatabaseIntegrity`](Module/Docs/Test-DbaXDatabaseIntegrity.md) |
| SQL Server Agent | [`Get-DbaXAgentJob`](Module/Docs/Get-DbaXAgentJob.md), [`Start-DbaXAgentJob`](Module/Docs/Start-DbaXAgentJob.md) |
| Security and configuration | [`Get-DbaXLogin`](Module/Docs/Get-DbaXLogin.md), [`Get-DbaXDatabaseUser`](Module/Docs/Get-DbaXDatabaseUser.md), [`Get-DbaXPermission`](Module/Docs/Get-DbaXPermission.md), [`Get-DbaXSpConfigure`](Module/Docs/Get-DbaXSpConfigure.md) |
| Monitor | [`Get-DbaXSqlServerMonitoring`](Module/Docs/Get-DbaXSqlServerMonitoring.md), [`Get-DbaXSQLiteDiagnostics`](Module/Docs/Get-DbaXSQLiteDiagnostics.md), [`Invoke-DbaXSQLiteMaintenance`](Module/Docs/Invoke-DbaXSQLiteMaintenance.md) |
| Write and copy tables | [`Write-DbaXTableData`](Module/Docs/Write-DbaXTableData.md), [`Invoke-DbaXBulkInsert`](Module/Docs/Invoke-DbaXBulkInsert.md), [`Copy-DbaXTableData`](Module/Docs/Copy-DbaXTableData.md), [`New-DbaXTableCopyDefinition`](Module/Docs/New-DbaXTableCopyDefinition.md), [`New-DbaXTableCopyPlan`](Module/Docs/New-DbaXTableCopyPlan.md), [`Get-DbaXTableCopyPlan`](Module/Docs/Get-DbaXTableCopyPlan.md) |
| Azure Tables | [`Get-DbaXAzureTableEntity`](Module/Docs/Get-DbaXAzureTableEntity.md), [`Write-DbaXAzureTableEntity`](Module/Docs/Write-DbaXAzureTableEntity.md), [`Copy-DbaXAzureTableData`](Module/Docs/Copy-DbaXAzureTableData.md) |

## Performance

Medians of ten measured iterations after two warmups, on PowerShell 7.6.10 and SQL Server 2025 Standard on the same
machine, against dbatools 2.8.2, PSWriteOffice 3.5.2 and ImportExcel 7.8.10, pinned to one 16-processor CPU domain.
Every lane validates its rows on the server. The [benchmark notes](docs/sqlserver-benchmark-notes.md) have the
commands and validation, and the scripts in [Module/Examples](Module/Examples) refresh these tables.

### Write to SQL Server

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

### Read from SQL Server

<!-- sqlserver-data-movement-read-benchmark:start -->
| Scenario | Variables | Host | Operation | DbaClientX | dbatools | Result |
| --- | --- | --- | --- | ---: | ---: | --- |
| 25000 rows / DataTableAll | ReadShape=DataTableAll, RowCount=25000 | Core-7.6.10 | Read | 1.00x (23ms) | 1.81x (41ms) | DbaClientX fastest |
| 25000 rows / PSObjectAll | ReadShape=PSObjectAll, RowCount=25000 | Core-7.6.10 | Read | 1.00x (164ms) | 1.35x (221ms) | DbaClientX fastest |
| 250000 rows / DataTableAll | ReadShape=DataTableAll, RowCount=250000 | Core-7.6.10 | Read | 1.00x (274ms) | 1.52x (416ms) | DbaClientX fastest |
| 250000 rows / PSObjectAll | ReadShape=PSObjectAll, RowCount=250000 | Core-7.6.10 | Read | 1.00x (3.25s) | 1.08x (3.52s) | DbaClientX fastest |
<!-- sqlserver-data-movement-read-benchmark:end -->

### Copy a table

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

### Export to CSV

<!-- sqlserver-csv-export-benchmark:start -->
| Scenario | Variables | Host | Operation | DbaClientXReader | dbatools | Result |
| --- | --- | --- | --- | ---: | ---: | --- |
| 100000 rows / CSV export | RowCount=100000 | Core-7.6.10 | Export | 2.14x (274ms) | 1.00x (128ms) | dbatools fastest |
| 1000000 rows / CSV export | RowCount=1000000 | Core-7.6.10 | Export | 1.12x (653ms) | 1.00x (584ms) | dbatools fastest |
<!-- sqlserver-csv-export-benchmark:end -->

### Import from CSV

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

### SQL Server to file and back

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

- **CSV export** is bound by the CSV writer, so this row moves with OfficeIMO.Csv releases.
- **Typed round trips into an auto-created table** were measured when `-AutoCreateTable` still created
  `nvarchar(max)` for text without a known length. Text columns are now sized from the data, which made a
  100,000-row reader write about four times faster; those rows have not been measured again yet. Into the same
  existing table (the Mapped rows) DbaClientX ties or leads.

A 25,000-row SQL Server to XLSX to SQL Server round trip took 107 ms with DbaClientX and PSWriteOffice, against
2.89 s with ImportExcel 7.8.10.

## Documentation

| Read | For |
| --- | --- |
| [Command help](Module/Docs/Readme.md) | Every cmdlet, its parameters and examples |
| [Coming from dbatools](docs/coming-from-dbatools.md) | Parameter and command equivalents, and behavior that differs |
| [PowerShell guide](docs/powershell-guide.md) | Writing table data, SQLite, Azure Tables, metadata, transactions |
| [Data movement](docs/data-movement.md) | Files, staging tables and copies between providers |
| [Verified and resumable table copies](docs/table-copy.md) | Content verification and checkpoints in the .NET copy engine |
| [.NET guide](docs/dotnet-guide.md) | Queries, streaming, bulk inserts, the query builder and paging |
| [Architecture boundaries](docs/architecture-boundaries.md) | Which project owns what |
| [PowerShell examples](Module/Examples) and [C# examples](DbaClientX.Examples) | Runnable scripts and programs |

## Supported platforms

| Component | Windows | Linux and macOS |
| --- | --- | --- |
| PowerShell module | Windows PowerShell 5.1, PowerShell 7.6 or later | PowerShell 7.6 or later |
| Provider libraries | .NET Framework 4.7.2, .NET 10 | .NET 10 |

## FabricClientX

This repository also builds FabricClientX, a separate PowerShell module and set of .NET packages for Microsoft Fabric
and Power BI automation, with its own version and releases.

[![FabricClientX](https://img.shields.io/powershellgallery/v/FabricClientX.svg?label=FabricClientX)](https://www.powershellgallery.com/packages/FabricClientX)
[![FabricClientX.Core](https://img.shields.io/nuget/v/FabricClientX.Core?label=FabricClientX.Core)](https://www.nuget.org/packages/FabricClientX.Core)
[![FabricClientX.PowerBI](https://img.shields.io/nuget/v/FabricClientX.PowerBI?label=FabricClientX.PowerBI)](https://www.nuget.org/packages/FabricClientX.PowerBI)
[![FabricClientX.OfficeIMO](https://img.shields.io/nuget/v/FabricClientX.OfficeIMO?label=FabricClientX.OfficeIMO)](https://www.nuget.org/packages/FabricClientX.OfficeIMO)

```powershell
Install-Module FabricClientX -Scope CurrentUser

$token = Get-AzAccessToken -ResourceUrl 'https://api.fabric.microsoft.com' -AsSecureString
$fabric = New-FabricXTokenProvider -AccessToken $token.Token -ExpiresOn $token.ExpiresOn
Get-FabricXWorkspace -TokenProvider $fabric | ForEach-Object { Get-FabricXItem -TokenProvider $fabric -WorkspaceId $_.Id }
```

| Task | Commands |
| --- | --- |
| Sign in with a token you acquired | [`New-FabricXTokenProvider`](Module-FabricClientX/Docs/New-FabricXTokenProvider.md), [`New-FabricXWarehouseConnectionOptions`](Module-FabricClientX/Docs/New-FabricXWarehouseConnectionOptions.md) |
| Find workspaces and items | [`Get-FabricXWorkspace`](Module-FabricClientX/Docs/Get-FabricXWorkspace.md), [`Get-FabricXItem`](Module-FabricClientX/Docs/Get-FabricXItem.md) |
| Refresh Power BI semantic models | [`Get-FabricXPowerBISemanticModel`](Module-FabricClientX/Docs/Get-FabricXPowerBISemanticModel.md), [`Invoke-FabricXPowerBIRefresh`](Module-FabricClientX/Docs/Invoke-FabricXPowerBIRefresh.md), [`Stop-FabricXPowerBIRefresh`](Module-FabricClientX/Docs/Stop-FabricXPowerBIRefresh.md) |
| Load a CSV into Fabric Warehouse, then refresh | [`Invoke-FabricXCsvWorkflow`](Module-FabricClientX/Docs/Invoke-FabricXCsvWorkflow.md) |

| Package | For |
| --- | --- |
| [FabricClientX.Core](FabricClientX.Core) | Fabric REST transport, workspaces and items. Depends on `DBAClientX.Core` but on no database provider |
| [FabricClientX.PowerBI](FabricClientX.PowerBI) | Power BI semantic models and refreshes |
| [FabricClientX.OfficeIMO](FabricClientX.OfficeIMO) | CSV to Fabric Warehouse through `DBAClientX.SqlServer`, with an optional Power BI refresh |

FabricClientX never acquires or stores credentials: pass it a token you got from `Get-AzAccessToken` or your own
identity code. The [module README](Module-FabricClientX/README.md) has more examples, and
[the architecture decision](docs/architecture-decision.md) explains why the two families share this repository.

## Build and test

```powershell
dotnet build DbaClientX.sln -c Release
dotnet test DbaClientX.sln -c Release --no-build
.\Module\DbaClientX.Tests.ps1
.\Module-FabricClientX\FabricClientX.Tests.ps1
```

Live database tests run only when their connection variable is set, for example
`DBACLIENTX_SQLSERVER_TEST_CONNECTION` or `DBACLIENTX_POSTGRESQL_TEST_CONNECTION`. [Running the live database tests](docs/testing.md)
lists them all and the destructive SQL Server probes.

Build the module, or regenerate command help from the cmdlet documentation:

```powershell
.\Module\Build\Build-Module.ps1 -RunMode Build -SignModule $false
.\Module\Build\Build-Module.ps1 -RunMode Documentation
```

The module and its NuGet packages share one version and are released together through `Module/Build/Build-Module.ps1`.
FabricClientX does the same through `Module-FabricClientX/Build/Build-Module.ps1`. `Build/Build-Project.ps1 -Plan $true`
shows the package plan without changing versions.
