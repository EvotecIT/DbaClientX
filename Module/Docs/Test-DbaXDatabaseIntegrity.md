---
external help file: DbaClientX-help.xml
Module Name: DbaClientX
online version: https://github.com/EvotecIT/DbaClientX
schema: 2.0.0
---
# Test-DbaXDatabaseIntegrity
## SYNOPSIS
Runs DBCC CHECKDB against SQL Server databases.

## SYNTAX
### __AllParameterSets
```powershell
Test-DbaXDatabaseIntegrity [-Server] <SqlServerConnectionSettings[]> [-Database] <string[]> [-PhysicalOnly] [-IncludeMessage] [-MaxIssues <int>] [-CommandTimeout <int>] [-Username <string>] [-Password <string>] [-Credential <pscredential>] [-AccessToken <Object>] [-TrustServerCertificate] [-ApplicationIntent <ApplicationIntent>] [-MultiSubnetFailover] [-Port <int>] [-ConnectTimeout <int>] [-ApplicationName <string>] [<CommonParameters>]
```

## DESCRIPTION
Returns one result per database with the issue count, the first issues found and how long the check took. No repair option is ever used. CHECKDB can use substantial CPU, I/O and tempdb space, so schedule it as you would any integrity check.

Issue messages are left out unless -IncludeMessage is set, because they can contain data values.

## EXAMPLES

### EXAMPLE 1
```powershell
PS> Test-DbaXDatabaseIntegrity -SqlInstance sql01 -Database AppDb
```

Succeeded is true when CHECKDB reported no issues.

### EXAMPLE 2
```powershell
PS> 'sql01', 'sql02' | Test-DbaXDatabaseIntegrity -Database AppDb -PhysicalOnly
```

Physical-only checks read every page but skip logical consistency checks.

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
Databases to check.

```yaml
Type: String[]
Parameter Sets: __AllParameterSets
Aliases: TargetDatabaseName, Name
Possible values:

Required: True
Position: 1
Default value: None
Accept pipeline input: True (ByPropertyName)
Accept wildcard characters: False
```

### -IncludeMessage
Includes the text of each issue CHECKDB reports.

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

### -MaxIssues
Most issues to return for each database. Defaults to 1000; the issue count is always complete.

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

### -PhysicalOnly
Runs CHECKDB WITH PHYSICAL_ONLY.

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

- `DBAClientX.SqlServerIntegrityCheckResult`

## RELATED LINKS

- None
