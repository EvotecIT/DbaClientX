# DbaClientX PowerShell Module

Query, stream and move data in SQL Server, PostgreSQL, MySQL, Oracle, SQLite and Azure Tables, and look after SQL
Server, from Windows PowerShell 5.1 and PowerShell 7.

[![PowerShell Gallery version](https://img.shields.io/powershellgallery/v/DbaClientX.svg)](https://www.powershellgallery.com/packages/DbaClientX)
[![PowerShell Gallery downloads](https://img.shields.io/powershellgallery/dt/DbaClientX.svg)](https://www.powershellgallery.com/packages/DbaClientX)

Install the module, import it, and use the cmdlets from regular scripts, scheduled jobs, or migration tools.

```powershell
Install-Module DbaClientX -Scope CurrentUser
Import-Module DbaClientX
```

Every command has a help page in [Docs](Docs/Readme.md), and `Get-Help <command> -Examples` shows the same examples.
The [repository README](../README.md) gives a short tour, and [Coming from dbatools](../docs/coming-from-dbatools.md)
maps dbatools parameters and commands to DbaClientX.

## Connect Once

The SQL Server query, management, monitoring and backup commands take a server name, a `New-DbaXConnection` result or
pipeline input, with the same sign-in parameters, including `-AccessToken` for Microsoft Entra ID:

```powershell
$sql = New-DbaXConnection -Server 'sql01' -Database 'App' -SqlCredential (Get-Credential) -TrustServerCertificate
Invoke-DbaXQuery -Server $sql -Query 'SELECT COUNT(*) FROM dbo.Users' -As SingleValue
'sql01', 'sql02' | Invoke-DbaXQuery -Database 'App' -InputFile '.\Reports\Sessions.sql' -AppendServerInstance
Start-DbaXAgentJob -Server $sql -Name 'Nightly ETL' -Wait
```

## Look After SQL Server

```powershell
# Back up to new, verified files, restore as a new database and run CHECKDB on it.
Backup-DbaXDatabase -Server 'sql01' -Database 'App' -Path 'D:\Backups' -CopyOnly |
    Restore-DbaXDatabase -DatabaseName 'App_Verify' -DestinationDirectory 'D:\Data' |
    Test-DbaXDatabaseIntegrity

# Start the backup jobs on two servers and wait for each outcome.
Get-DbaXAgentJob -Server 'sql01', 'sql02' -Name 'DatabaseBackup*' | Start-DbaXAgentJob -Wait

# Review sign-in and permissions.
Get-DbaXLogin -Server 'sql01' | Where-Object IsDisabled
Get-DbaXDatabaseUser -Server 'sql01' -Database 'App'
Get-DbaXPermission -Server 'sql01' -Database 'App' -Principal 'app_reader'
Get-DbaXSpConfigure -Server 'sql01'
```

Backups never overwrite a file and restores never replace a database. Paths are resolved by the SQL Server service on
its own host.

## Run Several SQL Server Commands In One Transaction

Use `Invoke-DbaXTransaction` when the script block should commit only after every command succeeds. An error that a cmdlet in the block reports stops the block and rolls the transaction back. To let one cmdlet fail without undoing the rest, give it its own `-ErrorAction` or catch its error inside the block.

Errors from functions of script modules and exit codes of programs do not stop the block. Call such functions with `-ErrorAction Stop`; after a program, check `$LASTEXITCODE` and throw.

```powershell
Invoke-DbaXTransaction -Server 'sql01' -Database 'App' -ScriptBlock {
    param($client)

    $client.ExecuteNonQuery(
        'sql01',
        'App',
        $true,
        'UPDATE dbo.Users SET IsActive = 1 WHERE Id = 1',
        $null,
        $true)

    $client.Query(
        'sql01',
        'App',
        $true,
        'SELECT @@TRANCOUNT AS OpenTransactions',
        $null,
        $true)
}
```

Use the provider-specific transaction helpers when the target is not SQL Server. They follow the same script-block lifecycle:

- `Invoke-DbaXMySqlTransaction`
- `Invoke-DbaXOracleTransaction`
- `Invoke-DbaXSQLiteTransaction`
- `Invoke-DbaXPostgreSqlTransaction`

After a failed SQL statement PostgreSQL discards the whole transaction, even when the block catches the error, unless the script uses a savepoint.
A statement such as INSERT OR ROLLBACK undoes the SQLite transaction itself when it fails, even when the block catches the error.

## Move Rows Into Tables

Use `Write-DbaXTableData` when you already have rows in PowerShell and want the provider package to own the bulk write. SQL Server `IDataReader` input streams directly into `SqlBulkCopy`; when passing a reader through `-InputObject`, wrap it as `-InputObject (, $reader)` so PowerShell treats it as one object:

```powershell
$rows = 1..100 | ForEach-Object {
    [pscustomobject]@{
        Id = $_
        DisplayName = "Row $_"
    }
}

$rows | Write-DbaXTableData `
    -Provider SqlServer `
    -ConnectionString 'Server=.;Database=tempdb;Encrypt=True;TrustServerCertificate=True;Integrated Security=True' `
    -DestinationTable 'dbo.ImportRows' `
    -AutoCreateTable `
    -BatchSize 5000 `
    -PassThru
```

Use `Copy-DbaXTableData` when the source and destination are both database tables:

```powershell
Copy-DbaXTableData `
    -SourceProvider SQLite `
    -SourceConnectionString 'Data Source=C:\Data\history.db' `
    -SourceTable 'ProbeResults' `
    -DestinationProvider SqlServer `
    -DestinationConnectionString 'Server=.;Database=History;Encrypt=True;TrustServerCertificate=True;Integrated Security=True' `
    -DestinationTable 'dbo.ProbeResults' `
    -OrderBy Id `
    -BatchSize 5000 `
    -PassThru
```

## Pair With PSWriteOffice For CSV And Excel

Use PSWriteOffice for the file format and DbaClientX for the database write:

```powershell
$reader = $null
try {
    $reader = Import-OfficeCsv .\Users.csv -As DataReader -InferSchema
    Write-DbaXTableData `
        -Provider SqlServer `
        -ConnectionString 'Server=.;Database=tempdb;Encrypt=True;TrustServerCertificate=True;Integrated Security=True' `
        -DestinationTable 'dbo.ImportUsers' `
        -InputObject (, $reader) `
        -AutoCreateTable `
        -BatchSize 5000
} finally {
    if ($null -ne $reader) {
        $reader.Dispose()
    }
}

Import-OfficeExcel .\Users.xlsx -As DataTable |
    Write-DbaXTableData `
        -Provider SqlServer `
        -ConnectionString 'Server=.;Database=tempdb;Encrypt=True;TrustServerCertificate=True;Integrated Security=True' `
        -DestinationTable 'dbo.ImportUsersFromExcel' `
        -AutoCreateTable `
        -BatchSize 5000
```

For full workflow proof, run `Module/Examples/Example.CsvRoundTrip.ps1`, `Module/Examples/Example.ExcelRoundTrip.ps1`, or `Module/Examples/Benchmark.OfficeFileRoundTrip.ps1`.

The scripts in `Module/Examples` are runnable how-to examples. They use `Import-Module DbaClientX` and public cmdlet parameters, not local build-output paths.

## More

- [Command help](Docs/Readme.md) for every cmdlet, also available through `Get-Help`
- [Coming from dbatools](../docs/coming-from-dbatools.md)
- [PowerShell guide](../docs/powershell-guide.md) and [data movement](../docs/data-movement.md)
- [Repository README](../README.md), with benchmarks and the .NET packages
