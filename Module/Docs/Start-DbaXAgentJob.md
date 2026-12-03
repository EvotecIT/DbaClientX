---
external help file: DbaClientX-help.xml
Module Name: DbaClientX
online version: https://github.com/EvotecIT/DbaClientX
schema: 2.0.0
---
# Start-DbaXAgentJob
## SYNOPSIS
Starts SQL Server Agent jobs, and optionally waits for them to finish.

## SYNTAX
### __AllParameterSets
```powershell
Start-DbaXAgentJob [-Server] <SqlServerConnectionSettings[]> [-Name] <string[]> [-StepName <string>] [-Wait] [-Username <string>] [-Password <string>] [-Credential <pscredential>] [-AccessToken <Object>] [-TrustServerCertificate] [-ApplicationIntent <ApplicationIntent>] [-MultiSubnetFailover] [-Port <int>] [-ConnectTimeout <int>] [-ApplicationName <string>] [-WhatIf] [-Confirm] [<CommonParameters>]
```

## DESCRIPTION
Starts each job with msdb.dbo.sp_start_job. Without -Wait the result has Outcome Started and the job runs on in the background. With -Wait the cmdlet returns when the run finishes, with its outcome and history message. Stopping the command (Ctrl+C) stops waiting but leaves the job running.

SQL Server refuses to start a job that is already running; that is reported as an error for that job and the rest still start.

## EXAMPLES

### EXAMPLE 1
```powershell
PS> Start-DbaXAgentJob -Server sql01 -Name 'Nightly ETL' -Wait
```

Returns when the job finishes. Outcome is Succeeded, Failed, Retry or Canceled.

### EXAMPLE 2
```powershell
PS> Get-DbaXAgentJob -Server sql01, sql02 -Name 'DatabaseBackup*' | Start-DbaXAgentJob -WhatIf
```

Shows which jobs would start on which server. Remove -WhatIf to start them.

### EXAMPLE 3
```powershell
PS> Start-DbaXAgentJob -Server sql01 -Name 'Nightly ETL' -StepName 'Load warehouse' -Wait
```

Skips the steps before 'Load warehouse'.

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

### -Name
Exact names of the jobs to start.

```yaml
Type: String[]
Parameter Sets: __AllParameterSets
Aliases: Job
Possible values:

Required: True
Position: 1
Default value: None
Accept pipeline input: True (ByPropertyName)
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
One or more SQL Server instances: names, connection strings, or connections from New-DbaXConnection. Jobs from
Get-DbaXAgentJob can be piped in; their SqlInstance and Name properties bind to -Server and -Name.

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

### -StepName
Step to start at instead of the job's start step.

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

### -Wait
Waits for each job to finish before starting the next one, and returns its outcome.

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

### CommonParameters
This cmdlet supports the common parameters: -Debug, -ErrorAction, -ErrorVariable, -InformationAction, -InformationVariable, -OutVariable, -OutBuffer, -PipelineVariable, -Verbose, -WarningAction, and -WarningVariable. For more information, see [about_CommonParameters](http://go.microsoft.com/fwlink/?LinkID=113216).

## INPUTS

- `DBAClientX.SqlServerConnectionSettings[]`
- `System.String[]`

## OUTPUTS

- `DBAClientX.SqlServerManagement.SqlServerAgentJobRun`

## RELATED LINKS

- None
