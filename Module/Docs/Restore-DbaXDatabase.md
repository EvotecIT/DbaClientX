---
external help file: DbaClientX-help.xml
Module Name: DbaClientX
online version: https://github.com/EvotecIT/DbaClientX
schema: 2.0.0
---
# Restore-DbaXDatabase
## SYNOPSIS
Restores a SQL Server backup file as a new database.

## SYNTAX
### Directory (Default)
```powershell
Restore-DbaXDatabase [-Server] <SqlServerConnectionSettings[]> [-Path] <string> [-DatabaseName] <string> -DestinationDirectory <string> [-BackupIdentity <SqlServerBackupIdentity>] [-CommandTimeout <int>] [-Username <string>] [-Password <string>] [-Credential <pscredential>] [-AccessToken <Object>] [-TrustServerCertificate] [-ApplicationIntent <ApplicationIntent>] [-MultiSubnetFailover] [-Port <int>] [-ConnectTimeout <int>] [-ApplicationName <string>] [-WhatIf] [-Confirm] [<CommonParameters>]
```

### Map
```powershell
Restore-DbaXDatabase [-Server] <SqlServerConnectionSettings[]> [-Path] <string> [-DatabaseName] <string> -FileMapping <hashtable> [-BackupIdentity <SqlServerBackupIdentity>] [-CommandTimeout <int>] [-Username <string>] [-Password <string>] [-Credential <pscredential>] [-AccessToken <Object>] [-TrustServerCertificate] [-ApplicationIntent <ApplicationIntent>] [-MultiSubnetFailover] [-Port <int>] [-ConnectTimeout <int>] [-ApplicationName <string>] [-WhatIf] [-Confirm] [<CommonParameters>]
```

## DESCRIPTION
Reads and verifies the backup, places each database file in the destination you choose, and restores it under a new name. It never uses REPLACE, so an existing database is never overwritten; the restore fails if the name or files are already in use.

Paths are resolved on the SQL Server host. The restored database is left in place for your checks; remove it yourself when you no longer need it.

## EXAMPLES

### EXAMPLE 1
```powershell
PS> Restore-DbaXDatabase -SqlInstance sql01 -Path 'D:\Backups\AppDb.bak' -DatabaseName AppDb_Test -DestinationDirectory 'D:\Data'
```

Creates AppDb_Test with its data and log files in D:\Data, named after the new database and each logical file.

### EXAMPLE 2
```powershell
PS> Backup-DbaXDatabase -SqlInstance sql01 -Database AppDb -Path 'D:\Backups' -CopyOnly |
                Restore-DbaXDatabase -DatabaseName AppDb_Verify -DestinationDirectory 'D:\Data' |
                Test-DbaXDatabaseIntegrity
```

The restore result carries SqlInstance and the new database name, so it can be piped on.

## PARAMETERS

### -AccessToken
Microsoft Entra ID access token for Azure SQL, Managed Instance or Fabric. Takes a string, a SecureString,
or the output of Get-AzAccessToken. The token must be for the https://database.windows.net/ resource.

```yaml
Type: Object
Parameter Sets: Directory, Map
Aliases: None
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -ApplicationIntent
Declares the workload. ReadOnly lets an availability group listener route the connection to a readable
secondary replica.

```yaml
Type: ApplicationIntent
Parameter Sets: Directory, Map
Aliases: None
Possible values: ReadWrite, ReadOnly

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -ApplicationName
Application name reported to SQL Server, shown in sessions and traces.

```yaml
Type: String
Parameter Sets: Directory, Map
Aliases: None
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -BackupIdentity
Backup set the file must still contain. Results piped from Backup-DbaXDatabase and Test-DbaXBackup carry it,
so the restore fails if the file at Path now holds a different backup. Without it, the identity is read from
the file.

```yaml
Type: SqlServerBackupIdentity
Parameter Sets: Directory, Map
Aliases: Identity
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: True (ByPropertyName)
Accept wildcard characters: False
```

### -CommandTimeout
Timeout in seconds for each command. Defaults to one hour.

```yaml
Type: Int32
Parameter Sets: Directory, Map
Aliases: None
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -ConnectTimeout
Seconds to wait for a connection to open.

```yaml
Type: Int32
Parameter Sets: Directory, Map
Aliases: ConnectTimeoutSeconds
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -Credential
Optional SQL authentication credential.

```yaml
Type: PSCredential
Parameter Sets: Directory, Map
Aliases: SqlCredential
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -DatabaseName
Name of the new database. It must not exist yet.

```yaml
Type: String
Parameter Sets: Directory, Map
Aliases: RestoredDatabaseName, AsNew
Possible values:

Required: True
Position: 2
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -DestinationDirectory
Existing directory, as seen by the SQL Server service account, for every restored file. Files are named
after the new database and each logical file name.

```yaml
Type: String
Parameter Sets: Directory
Aliases: None
Possible values:

Required: True
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -FileMapping
Full destination path for each logical file in the backup, keyed by logical file name.

```yaml
Type: Hashtable
Parameter Sets: Map
Aliases: None
Possible values:

Required: True
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -MultiSubnetFailover
Connects to every IP address of an availability group listener in parallel, for faster failover.

```yaml
Type: SwitchParameter
Parameter Sets: Directory, Map
Aliases: None
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -Password
Optional password for SQL authentication.

```yaml
Type: String
Parameter Sets: Directory, Map
Aliases: None
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -Path
Backup file, as seen by the SQL Server service account.

```yaml
Type: String
Parameter Sets: Directory, Map
Aliases: ServerBackupPath, FullName
Possible values:

Required: True
Position: 1
Default value: None
Accept pipeline input: True (ByPropertyName)
Accept wildcard characters: False
```

### -Port
Optional TCP port, for servers that do not listen on the default port.

```yaml
Type: Int32
Parameter Sets: Directory, Map
Aliases: None
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -Server
SQL Server instance: a name, a connection string, or a connection from New-DbaXConnection. Instance names, and
objects with a SqlInstance property such as the output of these cmdlets or dbatools, can come from the pipeline.

```yaml
Type: SqlServerConnectionSettings[]
Parameter Sets: Directory, Map
Aliases: SqlInstance, Instance, DBServer
Possible values:

Required: True
Position: 0
Default value: None
Accept pipeline input: True (ByValue, ByPropertyName)
Accept wildcard characters: False
```

### -TrustServerCertificate
Trusts the SQL Server TLS certificate without validating the certificate chain.

```yaml
Type: SwitchParameter
Parameter Sets: Directory, Map
Aliases: None
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -Username
Optional user name for SQL authentication. Windows authentication is used when no credential is given.

```yaml
Type: String
Parameter Sets: Directory, Map
Aliases: None
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### CommonParameters
This cmdlet supports the common parameters: -Debug, -ErrorAction, -ErrorVariable, -InformationAction, -InformationVariable, -OutVariable, -OutBuffer, -PipelineVariable, -Verbose, -WarningAction, and -WarningVariable. For more information, see [about_CommonParameters](http://go.microsoft.com/fwlink/?LinkID=113216).

## INPUTS

- `System.String`
- `System.String[]`

## OUTPUTS

- `DBAClientX.SqlServerRestorePlan`

## RELATED LINKS

- None
