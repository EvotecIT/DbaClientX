---
Module Name: DbaClientX
Module Guid: c22cc272-c829-49e2-aaa1-58d3c36edb94
Download Help Link: https://github.com/EvotecIT/DbaClientX
Help Version: 1.0.23
Locale: en-US
---
# DbaClientX Module
## Description
Query, stream and move data in SQL Server, PostgreSQL, MySQL, Oracle and SQLite from Windows PowerShell 5.1 and PowerShell 7: streaming results, fast bulk copy, SSMS-style GO scripts across many servers, metadata and plan-first table copies.

## DbaClientX Cmdlets
### [Backup-DbaXDatabase](Backup-DbaXDatabase.md)
Backs up SQL Server databases to new, verified disk files.

### [ConvertTo-DbaXParameterMap](ConvertTo-DbaXParameterMap.md)
Converts objects into provider parameter dictionaries using the DbaClientX parameter mapper.

### [Copy-DbaXAzureTableData](Copy-DbaXAzureTableData.md)
Copies Azure Table data between storage accounts or Table API endpoints.

### [Copy-DbaXTableData](Copy-DbaXTableData.md)
Copies table data from one DbaClientX provider connection to another using paged reads and provider-native bulk writes.

### [Get-DbaXAgentJob](Get-DbaXAgentJob.md)
Gets SQL Server Agent jobs from one or more servers.

### [Get-DbaXAzureTableEntity](Get-DbaXAzureTableEntity.md)
Reads Azure Table entities with native continuation-token paging.

### [Get-DbaXDatabaseUser](Get-DbaXDatabaseUser.md)
Gets the users of a SQL Server database.

### [Get-DbaXLogin](Get-DbaXLogin.md)
Gets SQL Server logins from one or more servers.

### [Get-DbaXMetadata](Get-DbaXMetadata.md)
Gets database metadata without requiring SQL Server Management Objects.

### [Get-DbaXPermission](Get-DbaXPermission.md)
Gets explicit permissions granted or denied on a SQL Server.

### [Get-DbaXProviderCapability](Get-DbaXProviderCapability.md)
Gets the capabilities exposed by DbaClientX providers.

### [Get-DbaXSpConfigure](Get-DbaXSpConfigure.md)
Gets SQL Server configuration options, as sp_configure shows them.

### [Get-DbaXSQLiteDiagnostics](Get-DbaXSQLiteDiagnostics.md)
Collects SQLite file and database diagnostics through the DbaClientX SQLite provider.

### [Get-DbaXSqlServerManagement](Get-DbaXSqlServerManagement.md)
Gets SQL Server-specific management metadata without requiring SQL Server Management Objects.

### [Get-DbaXSqlServerMonitoring](Get-DbaXSqlServerMonitoring.md)
Collects a SQL Server monitoring snapshot through the DbaClientX SQL Server provider.

### [Get-DbaXTableCopyPlan](Get-DbaXTableCopyPlan.md)
Discovers provider metadata and builds a DbaClientX table-copy plan.

### [Invoke-DbaXBulkInsert](Invoke-DbaXBulkInsert.md)
Invokes a provider-native DbaClientX bulk insert from tabular PowerShell input.

### [Invoke-DbaXMySql](Invoke-DbaXMySql.md)
Invokes commands against a MySQL database.

### [Invoke-DbaXMySqlNonQuery](Invoke-DbaXMySqlNonQuery.md)
Executes a non-query SQL command against MySQL.

### [Invoke-DbaXMySqlScalar](Invoke-DbaXMySqlScalar.md)
Executes a scalar SQL query against MySQL.

### [Invoke-DbaXMySqlTransaction](Invoke-DbaXMySqlTransaction.md)
Runs a script block inside a MySQL transaction.

### [Invoke-DbaXNonQuery](Invoke-DbaXNonQuery.md)
Executes a non-query SQL command against SQL Server.

### [Invoke-DbaXOracle](Invoke-DbaXOracle.md)
Invokes commands against an Oracle database.

### [Invoke-DbaXOracleNonQuery](Invoke-DbaXOracleNonQuery.md)
Executes a non-query SQL command against Oracle.

### [Invoke-DbaXOracleScalar](Invoke-DbaXOracleScalar.md)
Executes a scalar SQL query against Oracle.

### [Invoke-DbaXOracleTransaction](Invoke-DbaXOracleTransaction.md)
Runs a script block inside an Oracle transaction.

### [Invoke-DbaXPostgreSql](Invoke-DbaXPostgreSql.md)
Invokes commands against a PostgreSQL database.

### [Invoke-DbaXPostgreSqlNonQuery](Invoke-DbaXPostgreSqlNonQuery.md)
Executes a non-query SQL command against PostgreSQL.

### [Invoke-DbaXPostgreSqlScalar](Invoke-DbaXPostgreSqlScalar.md)
Executes a scalar SQL query against PostgreSQL.

### [Invoke-DbaXPostgreSqlTransaction](Invoke-DbaXPostgreSqlTransaction.md)
Runs a script block inside a PostgreSQL transaction.

### [Invoke-DbaXQuery](Invoke-DbaXQuery.md)
Invokes a SQL Server query or stored procedure.

### [Invoke-DbaXQueryStream](Invoke-DbaXQueryStream.md)
Streams query rows through a DbaClientX provider.

### [Invoke-DbaXSQLite](Invoke-DbaXSQLite.md)
Invokes a query against a SQLite database.

### [Invoke-DbaXSQLiteMaintenance](Invoke-DbaXSQLiteMaintenance.md)
Runs SQLite maintenance operations through the DbaClientX SQLite provider.

### [Invoke-DbaXSQLiteNonQuery](Invoke-DbaXSQLiteNonQuery.md)
Executes a SQL command against a SQLite database and returns the number of affected rows.

### [Invoke-DbaXSQLiteScalar](Invoke-DbaXSQLiteScalar.md)
Executes a scalar SQL query against a SQLite database.

### [Invoke-DbaXSQLiteTransaction](Invoke-DbaXSQLiteTransaction.md)
Runs a script block inside a SQLite transaction.

### [Invoke-DbaXStoredProcedure](Invoke-DbaXStoredProcedure.md)
Invokes a stored procedure through a DbaClientX provider.

### [Invoke-DbaXTransaction](Invoke-DbaXTransaction.md)
Runs a script block inside a SQL Server transaction.

### [New-DbaXConnection](New-DbaXConnection.md)
Creates reusable SQL Server connection settings that every DbaClientX SQL Server cmdlet accepts.

### [New-DbaXConnectionString](New-DbaXConnectionString.md)
Builds a provider connection string using the matching DbaClientX C# provider.

### [New-DbaXQuery](New-DbaXQuery.md)
Creates SQL query-builder objects using the DbaClientX core query builder.

### [New-DbaXTableCopyDefinition](New-DbaXTableCopyDefinition.md)
Creates a DbaClientX table-copy definition.

### [New-DbaXTableCopyPlan](New-DbaXTableCopyPlan.md)
Builds a table-copy plan from supplied DbaClientX metadata objects.

### [Restore-DbaXDatabase](Restore-DbaXDatabase.md)
Restores a SQL Server backup file as a new database.

### [Start-DbaXAgentJob](Start-DbaXAgentJob.md)
Starts SQL Server Agent jobs, and optionally waits for them to finish.

### [Test-DbaXBackup](Test-DbaXBackup.md)
Verifies SQL Server backup files and returns their headers.

### [Test-DbaXConnection](Test-DbaXConnection.md)
Validates and optionally pings a DbaClientX provider connection string or SQL Server instance.

### [Test-DbaXDatabaseIntegrity](Test-DbaXDatabaseIntegrity.md)
Runs DBCC CHECKDB against SQL Server databases.

### [Write-DbaXAzureTableEntity](Write-DbaXAzureTableEntity.md)
Writes PowerShell pipeline objects to Azure Tables in partition-safe transactions.

### [Write-DbaXTableData](Write-DbaXTableData.md)
Writes tabular pipeline input to a database table using provider-native bulk insert APIs.
