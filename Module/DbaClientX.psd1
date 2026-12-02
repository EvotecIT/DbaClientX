@{
    AliasesToExport      = @()
    Author               = 'Przemyslaw Klys'
    CmdletsToExport      = @('Backup-DbaXDatabase', 'ConvertTo-DbaXParameterMap', 'Copy-DbaXAzureTableData', 'Copy-DbaXTableData', 'Get-DbaXAgentJob', 'Get-DbaXAzureTableEntity', 'Get-DbaXDatabaseUser', 'Get-DbaXLogin', 'Get-DbaXMetadata', 'Get-DbaXPermission', 'Get-DbaXProviderCapability', 'Get-DbaXSpConfigure', 'Get-DbaXSQLiteDiagnostics', 'Get-DbaXSqlServerManagement', 'Get-DbaXSqlServerMonitoring', 'Get-DbaXTableCopyPlan', 'Invoke-DbaXBulkInsert', 'Invoke-DbaXMySql', 'Invoke-DbaXMySqlNonQuery', 'Invoke-DbaXMySqlScalar', 'Invoke-DbaXMySqlTransaction', 'Invoke-DbaXNonQuery', 'Invoke-DbaXOracle', 'Invoke-DbaXOracleNonQuery', 'Invoke-DbaXOracleScalar', 'Invoke-DbaXOracleTransaction', 'Invoke-DbaXPostgreSql', 'Invoke-DbaXPostgreSqlNonQuery', 'Invoke-DbaXPostgreSqlScalar', 'Invoke-DbaXPostgreSqlTransaction', 'Invoke-DbaXQuery', 'Invoke-DbaXQueryStream', 'Invoke-DbaXSQLite', 'Invoke-DbaXSQLiteMaintenance', 'Invoke-DbaXSQLiteNonQuery', 'Invoke-DbaXSQLiteScalar', 'Invoke-DbaXSQLiteTransaction', 'Invoke-DbaXStoredProcedure', 'Invoke-DbaXTransaction', 'New-DbaXConnection', 'New-DbaXConnectionString', 'New-DbaXQuery', 'New-DbaXTableCopyDefinition', 'New-DbaXTableCopyPlan', 'Restore-DbaXDatabase', 'Start-DbaXAgentJob', 'Test-DbaXBackup', 'Test-DbaXConnection', 'Test-DbaXDatabaseIntegrity', 'Write-DbaXAzureTableEntity', 'Write-DbaXTableData')
    CompanyName          = 'Evotec'
    CompatiblePSEditions = @('Desktop', 'Core')
    Copyright            = '(c) 2011 - 2026 Przemyslaw Klys @ Evotec. All rights reserved.'
    Description          = 'Query, stream and move data in SQL Server, PostgreSQL, MySQL, Oracle and SQLite from Windows PowerShell 5.1 and PowerShell 7: streaming results, fast bulk copy, SSMS-style GO scripts across many servers, metadata and plan-first table copies.'
    FunctionsToExport    = @()
    GUID                 = 'c22cc272-c829-49e2-aaa1-58d3c36edb94'
    ModuleVersion        = '1.0.23'
    PowerShellVersion    = '5.1'
    PrivateData          = @{
        PSData = @{
            ProjectUri                 = 'https://github.com/EvotecIT/DbaClientX'
            Tags                       = @('SqlServer', 'SQL', 'PostgreSQL', 'MySQL', 'MariaDB', 'Oracle', 'SQLite', 'Database', 'DBA', 'BulkCopy', 'ETL', 'Windows', 'MacOS', 'Linux')
            RequireLicenseAcceptance   = $false
            ExternalModuleDependencies = @()
        }
    }
    RootModule           = 'DbaClientX.psm1'
    RequiredModules      = @()
}
