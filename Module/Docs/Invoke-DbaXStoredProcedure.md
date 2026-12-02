---
external help file: DbaClientX-help.xml
Module Name: DbaClientX
online version: https://github.com/EvotecIT/DbaClientX
schema: 2.0.0
---
# Invoke-DbaXStoredProcedure
## SYNOPSIS
Invokes a stored procedure through a DbaClientX provider.

## SYNTAX
### ConnectionString (Default)
```powershell
Invoke-DbaXStoredProcedure -Provider <DbaXProvider> -ConnectionString <string> -Procedure <string> [-Parameters <hashtable>] [-UseTransaction] [-Stream] [-ReturnType <ReturnType>] [-QueryTimeout <int>] [-Username <string>] [-Password <string>] [-Credential <pscredential>] [-AccessToken <Object>] [-TrustServerCertificate] [-ApplicationIntent <ApplicationIntent>] [-MultiSubnetFailover] [-Port <int>] [-ConnectTimeout <int>] [-ApplicationName <string>] [-WhatIf] [-Confirm] [<CommonParameters>]
```

### Server
```powershell
Invoke-DbaXStoredProcedure -Server <SqlServerConnectionSettings[]> -Procedure <string> [-Database <string>] [-Parameters <hashtable>] [-UseTransaction] [-Stream] [-ReturnType <ReturnType>] [-QueryTimeout <int>] [-Username <string>] [-Password <string>] [-Credential <pscredential>] [-AccessToken <Object>] [-TrustServerCertificate] [-ApplicationIntent <ApplicationIntent>] [-MultiSubnetFailover] [-Port <int>] [-ConnectTimeout <int>] [-ApplicationName <string>] [-WhatIf] [-Confirm] [<CommonParameters>]
```

## DESCRIPTION
Invokes a stored procedure through a DbaClientX provider.

## EXAMPLES

### EXAMPLE 1
```powershell
PS> Invoke-DbaXStoredProcedure -Provider SqlServer -ConnectionString $connectionString -Procedure dbo.GetUsers -ReturnType PSObject
```

Executes the stored procedure and converts rows to PowerShell objects.

### EXAMPLE 2
```powershell
PS> 'sql01', 'sql02' | Invoke-DbaXStoredProcedure -Database app -Procedure dbo.GetUsers -TrustServerCertificate
```

Runs the procedure on each instance in turn.

## PARAMETERS

### -AccessToken
Microsoft Entra ID access token for Azure SQL, Managed Instance or Fabric. Takes a string, a SecureString,
or the output of Get-AzAccessToken. The token must be for the https://database.windows.net/ resource.

```yaml
Type: Object
Parameter Sets: ConnectionString, Server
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
Parameter Sets: ConnectionString, Server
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
Parameter Sets: ConnectionString, Server
Aliases: None
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -ConnectionString
Provider connection string.

```yaml
Type: String
Parameter Sets: ConnectionString
Aliases: None
Possible values:

Required: True
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -ConnectTimeout
Seconds to wait for a connection to open.

```yaml
Type: Int32
Parameter Sets: ConnectionString, Server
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
Parameter Sets: ConnectionString, Server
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
Parameter Sets: Server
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
Parameter Sets: ConnectionString, Server
Aliases: None
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -Parameters
Optional procedure parameters.

```yaml
Type: Hashtable
Parameter Sets: ConnectionString, Server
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
Parameter Sets: ConnectionString, Server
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
Parameter Sets: ConnectionString, Server
Aliases: None
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -Procedure
Stored procedure name.

```yaml
Type: String
Parameter Sets: ConnectionString, Server
Aliases: None
Possible values:

Required: True
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -Provider
Provider used to execute the stored procedure.

```yaml
Type: DbaXProvider
Parameter Sets: ConnectionString
Aliases: None
Possible values: SqlServer, PostgreSql, MySql, Oracle, SQLite

Required: True
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -QueryTimeout
Optional command timeout in seconds. Specify 0 for no timeout.

```yaml
Type: Int32
Parameter Sets: ConnectionString, Server
Aliases: None
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -ReturnType
Controls the returned object format. Defaults to PSObject so an ordinary PowerShell query emits every row.

```yaml
Type: ReturnType
Parameter Sets: ConnectionString, Server
Aliases: As
Possible values: DataSet, DataTable, DataRow, PSObject, SingleValue

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -Server
One or more SQL Server instances: names, connection strings, or connections from New-DbaXConnection.

```yaml
Type: SqlServerConnectionSettings[]
Parameter Sets: Server
Aliases: SqlInstance, Instance, DBServer
Possible values:

Required: True
Position: named
Default value: None
Accept pipeline input: True (ByValue, ByPropertyName)
Accept wildcard characters: False
```

### -Stream
Streams result rows instead of buffering the result. On Windows PowerShell 5.1 the result is still read in full and a warning says so.

```yaml
Type: SwitchParameter
Parameter Sets: ConnectionString, Server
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
Parameter Sets: ConnectionString, Server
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
Parameter Sets: ConnectionString, Server
Aliases: None
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -UseTransaction
Executes through an active provider transaction when supported.

```yaml
Type: SwitchParameter
Parameter Sets: ConnectionString, Server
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
