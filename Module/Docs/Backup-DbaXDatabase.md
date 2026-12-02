---
external help file: DbaClientX-help.xml
Module Name: DbaClientX
online version: https://github.com/EvotecIT/DbaClientX
schema: 2.0.0
---
# Backup-DbaXDatabase
## SYNOPSIS
Backs up SQL Server databases to new, verified disk files.

## SYNTAX
### __AllParameterSets
```powershell
Backup-DbaXDatabase [-Server] <SqlServerConnectionSettings[]> [-Database] <string[]> [-Path] <string> [-Type <SqlServerDiskBackupKind>] [-CopyOnly] [-CommandTimeout <int>] [-Username <string>] [-Password <string>] [-Credential <pscredential>] [-AccessToken <Object>] [-TrustServerCertificate] [-ApplicationIntent <ApplicationIntent>] [-MultiSubnetFailover] [-Port <int>] [-ConnectTimeout <int>] [-ApplicationName <string>] [-WhatIf] [-Confirm] [<CommonParameters>]
```

## DESCRIPTION
Each backup goes to a new file with a generated name in a directory the SQL Server service can write to, uses CHECKSUM, and is verified with RESTORE VERIFYONLY before the result is returned. Existing files are never overwritten.

The path is resolved on the SQL Server host, not on the computer running PowerShell.

## EXAMPLES

### EXAMPLE 1
```powershell
PS> Backup-DbaXDatabase -SqlInstance sql01 -Database AppDb -Path 'D:\Backups' -CopyOnly
```

Writes a copy-only full backup that does not change the differential base used by scheduled backups.

### EXAMPLE 2
```powershell
PS> 'sql01', 'sql02' | Backup-DbaXDatabase -Database AppDb -Path 'D:\Backups' -CopyOnly | Test-DbaXBackup
```

Each result carries SqlInstance, ServerBackupPath and BackupIdentity, so it can be piped to Test-DbaXBackup, and a Full result to Restore-DbaXDatabase, which then restores only that backup set.

## PARAMETERS

### -AccessToken
Microsoft Entra ID access token for Azure SQL, Managed Instance or Fabric. Takes a string, a SecureString,
or the output of Get-AzAccessToken. The token must be for the https://database.windows.net/ resource.

```yaml
Type: Object
Parameter Sets: __AllParameterSets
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
Parameter Sets: __AllParameterSets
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
Parameter Sets: __AllParameterSets
Aliases: None
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -CommandTimeout
Timeout in seconds for each command. Defaults to one hour.

```yaml
Type: Int32
Parameter Sets: __AllParameterSets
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
Parameter Sets: __AllParameterSets
Aliases: ConnectTimeoutSeconds
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -CopyOnly
Takes a copy-only backup, which leaves the differential base and log chain used by scheduled backups unchanged.
Not valid with differential backups.

```yaml
Type: SwitchParameter
Parameter Sets: __AllParameterSets
Aliases: None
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
Parameter Sets: __AllParameterSets
Aliases: SqlCredential
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -Database
Databases to back up.

```yaml
Type: String[]
Parameter Sets: __AllParameterSets
Aliases: None
Possible values:

Required: True
Position: 1
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -MultiSubnetFailover
Connects to every IP address of an availability group listener in parallel, for faster failover.

```yaml
Type: SwitchParameter
Parameter Sets: __AllParameterSets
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
Parameter Sets: __AllParameterSets
Aliases: None
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -Path
Existing directory, as seen by the SQL Server service account, that receives the backup files.

```yaml
Type: String
Parameter Sets: __AllParameterSets
Aliases: BackupDirectory
Possible values:

Required: True
Position: 2
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -Port
Optional TCP port, for servers that do not listen on the default port.

```yaml
Type: Int32
Parameter Sets: __AllParameterSets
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
Parameter Sets: __AllParameterSets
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
Parameter Sets: __AllParameterSets
Aliases: None
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -Type
Full, Differential or Log. Defaults to Full.

```yaml
Type: SqlServerDiskBackupKind
Parameter Sets: __AllParameterSets
Aliases: None
Possible values: Full, Log, Differential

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
Parameter Sets: __AllParameterSets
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

- `System.String[]`

## OUTPUTS

- `DBAClientX.SqlServerDiskBackupResult`

## RELATED LINKS

- None
