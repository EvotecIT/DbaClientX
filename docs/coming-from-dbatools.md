# Coming from dbatools

DbaClientX covers the query, data movement and recovery checks that most dbatools scripts use, and it does the
same for PostgreSQL, MySQL, Oracle and SQLite. It has no SMO dependency and runs on Windows PowerShell 5.1 and
PowerShell 7 on Windows, macOS and Linux.

It does not try to manage every SQL Server feature. Instance configuration, logins, Agent job authoring,
availability groups and migrations remain dbatools territory, and both modules can be loaded side by side.

## Parameters

| dbatools | DbaClientX |
| --- | --- |
| `-SqlInstance` | `-Server`, with `-SqlInstance` and `-Instance` as aliases |
| `-SqlCredential` | `-Credential`, with `-SqlCredential` as an alias |
| `-As DataRow`, `-As PSObject` | `-ReturnType`, with `-As` as an alias |
| `-File` | `-InputFile`, with `-File` and `-FilePath` as aliases |
| `-AppendServerInstance` | `-AppendServerInstance` |

The SQL Server query, script, backup, restore and integrity commands also take the server from the pipeline, either
as a plain name or as an object with a `SqlInstance` property, so dbatools output can be piped straight in. Other
commands, including the PostgreSQL, MySQL and Oracle ones, take `-Server` as a parameter only.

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
| List Agent jobs, logins, permissions | `Get-DbaAgentJob`, `Get-DbaLogin`, `Get-DbaPermission` | `Get-DbaXSqlServerManagement -Type AgentJob`, `ServerPrincipal`, `Permission` |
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
