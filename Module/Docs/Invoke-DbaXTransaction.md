---
external help file: DbaClientX-help.xml
Module Name: DbaClientX
online version: https://github.com/EvotecIT/DbaClientX
schema: 2.0.0
---
# Invoke-DbaXTransaction
## SYNOPSIS
Runs a script block inside a SQL Server transaction.

## SYNTAX
### __AllParameterSets
```powershell
Invoke-DbaXTransaction -Server <SqlServerConnectionSettings> -ScriptBlock <scriptblock> [-Database <string>] [-QueryTimeout <int>] [-IsolationLevel <IsolationLevel>] [-ArgumentList <Object[]>] [-Username <string>] [-Password <string>] [-Credential <pscredential>] [-AccessToken <Object>] [-TrustServerCertificate] [-ApplicationIntent <ApplicationIntent>] [-MultiSubnetFailover] [-Port <int>] [-ConnectTimeout <int>] [-ApplicationName <string>] [-WhatIf] [-Confirm] [<CommonParameters>]
```

## DESCRIPTION
Creates a SQL Server client, begins a transaction, invokes the script block, and commits on success.

An error that a cmdlet in the script block reports stops the block and rolls the transaction back. To let a cmdlet fail without undoing the rest, give it its own -ErrorAction or catch its error inside the block.

Errors from functions of script modules and exit codes of programs do not stop the block. Call such functions with -ErrorAction Stop; after a program, check $LASTEXITCODE and throw.

## EXAMPLES

### EXAMPLE 1
```powershell
Invoke-DbaXTransaction -Server 'sql01' -Database 'App' -ScriptBlock { param($client) $client.ExecuteNonQuery('sql01', 'App', $true, 'UPDATE Jobs SET Enabled = 1 WHERE Id = 42', $null, $true) }
```

Update a row through the transaction client. The cmdlet commits after the script block succeeds.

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

### -ArgumentList
Additional arguments passed to the script block after the transaction client.

```yaml
Type: Object[]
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
Database to run in. When omitted, the connection's database is used, or master.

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

### -IsolationLevel
Isolation level to use for the transaction.

```yaml
Type: IsolationLevel
Parameter Sets: __AllParameterSets
Aliases: None
Possible values: Chaos, ReadUncommitted, ReadCommitted, RepeatableRead, Serializable, Snapshot, Unspecified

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

### -QueryTimeout
Command timeout to assign to the transaction client. Specify 0 for no timeout.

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

### -ScriptBlock
Script block executed with the transaction client as the first argument.

```yaml
Type: ScriptBlock
Parameter Sets: __AllParameterSets
Aliases: None
Possible values:

Required: True
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -Server
SQL Server instance: a name, a connection string, or a connection from New-DbaXConnection, from a parameter or
the pipeline. Each piped server runs the script block in its own transaction.

```yaml
Type: SqlServerConnectionSettings
Parameter Sets: __AllParameterSets
Aliases: DBServer, SqlInstance, Instance
Possible values:

Required: True
Position: named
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

- `None`

## OUTPUTS

- `None`

## RELATED LINKS

- None
