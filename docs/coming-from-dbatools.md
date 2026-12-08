# Coming from dbatools

DbaClientX covers the query, data movement and recovery checks that most dbatools scripts use, and it does the
same for PostgreSQL, MySQL, Oracle and SQLite. It has no SMO dependency and runs on Windows PowerShell 5.1 and
PowerShell 7 on Windows, macOS and Linux.

It does not try to manage every SQL Server feature. Changing instance configuration, creating logins, authoring Agent
jobs, availability groups and migrations remain dbatools territory, and both modules can be loaded side by side.

## Parameters

| dbatools | DbaClientX |
| --- | --- |
| `-SqlInstance` | `-Server`, with `-SqlInstance` and `-Instance` as aliases |
| `-SqlCredential` | `-Credential`, with `-SqlCredential` as an alias |
| `-As DataRow`, `-As PSObject` | `-ReturnType`, with `-As` as an alias |
| `-File` | `-InputFile`, with `-File` and `-FilePath` as aliases |
| `-AppendServerInstance` | `-AppendServerInstance` |
| `Connect-DbaInstance` | `New-DbaXConnection`, whose result every SQL Server command takes as `-Server` |
| `-As SingleValue` | `-As SingleValue` returns the first value per batch |

The SQL Server query, script, management, metadata, monitoring, backup, restore and integrity commands take the
server from the pipeline, as a plain name, a `New-DbaXConnection` result or an object with a `SqlInstance` property,
so dbatools output can be piped straight in. They share the same sign-in and connection parameters, including
`-AccessToken` for Microsoft Entra ID, `-ApplicationIntent` and `-MultiSubnetFailover`. Other commands, including the
PostgreSQL, MySQL and Oracle ones, take `-Server` as a parameter only.

## Commands

| Task | dbatools | DbaClientX |
| --- | --- | --- |
| Run a query or script | `Invoke-DbaQuery` | `Invoke-DbaXQuery` |
| Run a script that returns no rows | `Invoke-DbaQuery` | `Invoke-DbaXNonQuery` |
| Stream a large result | `Invoke-DbaQuery` | `Invoke-DbaXQuery -Stream`, `Invoke-DbaXQueryStream` |
| Bulk load rows | `Write-DbaDbTableData` | `Write-DbaXTableData`, `Invoke-DbaXBulkInsert` |
| Copy a table between servers | `Copy-DbaDbTableData` | `Copy-DbaXTableData`, with `New-DbaXTableCopyPlan` to review first |
| Test a connection | `Test-DbaConnection` | `Test-DbaXConnection` |
| Back up a database | `Backup-DbaDatabase` | `Backup-DbaXDatabase` |
| Verify a backup file | `Test-DbaLastBackup -VerifyOnly` | `Test-DbaXBackup` |
| Restore as a new database | `Restore-DbaDatabase -DatabaseName` | `Restore-DbaXDatabase` |
| Run CHECKDB | No direct command; `Get-DbaLastGoodCheckDb` reports the last run | `Test-DbaXDatabaseIntegrity` |
| List Agent jobs | `Get-DbaAgentJob` | `Get-DbaXAgentJob` |
| Start an Agent job | `Start-DbaAgentJob -Wait` | `Start-DbaXAgentJob -Wait` |
| List logins, database users, permissions | `Get-DbaLogin`, `Get-DbaDbUser`, `Get-DbaPermission` | `Get-DbaXLogin`, `Get-DbaXDatabaseUser`, `Get-DbaXPermission` |
| Read sp_configure values | `Get-DbaSpConfigure` | `Get-DbaXSpConfigure` |
| Find a procedure or column | `Find-DbaStoredProcedure` | `Get-DbaXMetadata -Type Routine -Pattern`, `-Type Column -Pattern` |
| Other management metadata | | `Get-DbaXSqlServerManagement -Type` |
| Waits, backup and CHECKDB freshness | `Get-DbaWaitStatistic`, `Get-DbaLastBackup`, `Get-DbaLastGoodCheckDb` | `Get-DbaXSqlServerMonitoring -Scope WaitStatistics, BackupFreshness, CheckDbFreshness` |

## Behaviour that differs

- **Backups never overwrite.** `Backup-DbaXDatabase` writes each backup to a new file with a generated name and
  verifies it before returning. There is no `-FilePath` to an existing file.
- **Restores never replace.** `Restore-DbaXDatabase` always creates a new database and fails if the name or the
  destination files are in use. It restores one backup file; ordered chains are available from the .NET API.
- **Paths belong to the server.** Backup and restore paths are resolved by the SQL Server service on its own host.
- **Errors stay per target.** A failure on one server or database writes an error and the command continues with
  the rest, unless `-ErrorAction Stop` is set.
- **`GO` scripts share a connection.** Every batch in a script runs on the same connection for each server, so temp
  tables and `SET` options carry over, and a failing batch stops the rest of that script on that server.
- **Result formats differ.** dbatools' `-As PSObject` includes rows from every result set. DbaClientX returns rows
  from the first result set of each batch in this format. Use `-As DataSet` for all result sets. dbatools'
  `-As SingleValue` returns the first column of every row in the first result set. DbaClientX returns the
  first column of the first row and emits nothing for SQL NULL.
- **Parameter metadata differs.** Use `DbaParameterValue` in the DbaClientX `-Parameters` hashtable to set an
  input type or size. SQL Server output parameters and table-valued parameters use the DbaClientX .NET
  overloads that take native `DbParameter` instances. dbatools accepts those native parameters directly via
  `Invoke-DbaQuery -SqlParameter`.

## Using both modules

DbaClientX and dbatools can share a session on PowerShell 7 or Windows PowerShell 5.1. SQL Server connections using
Windows authentication or a SQL login support either import order. On Windows PowerShell 5.1, import DbaClientX
first or use a separate PowerShell process if Azure Tables, PostgreSQL, or SQL Server Entra access-token
authentication fails after dbatools loads a different version of a shared dependency.
