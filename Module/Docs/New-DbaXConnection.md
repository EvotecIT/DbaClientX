---
external help file: DbaClientX-help.xml
Module Name: DbaClientX
online version: https://github.com/EvotecIT/DbaClientX
schema: 2.0.0
---
# New-DbaXConnection
## SYNOPSIS
Creates reusable SQL Server connection settings that every DbaClientX SQL Server cmdlet accepts.

## SYNTAX
### __AllParameterSets
```powershell
New-DbaXConnection [-Server] <SqlServerConnectionSettings[]> [-Database <string>] [-Username <string>] [-Password <string>] [-Credential <pscredential>] [-AccessToken <Object>] [-TrustServerCertificate] [-ApplicationIntent <ApplicationIntent>] [-MultiSubnetFailover] [-Port <int>] [-ConnectTimeout <int>] [-ApplicationName <string>] [<CommonParameters>]
```

## DESCRIPTION
Returns settings, not an open connection: nothing connects until a command runs. Pass the result to -Server (or its
-SqlInstance alias) of any SQL Server cmdlet, or pipe it in. Parameters given to that cmdlet are applied on top,
so -Database or -Credential there wins over the value stored here.

## EXAMPLES

### EXAMPLE 1
```powershell
PS> $sql = New-DbaXConnection -Server sql01 -Database app -SqlCredential (Get-Credential) -TrustServerCertificate
Invoke-DbaXQuery -Server $sql -Query 'SELECT COUNT(*) FROM dbo.Users' -As SingleValue
Get-DbaXAgentJob -Server $sql
```

Stores the server, database and SQL login once and uses them for every command.

### EXAMPLE 2
```powershell
PS> $token = Get-AzAccessToken -ResourceUrl 'https://database.windows.net/'
$sql = New-DbaXConnection -Server 'myserver.database.windows.net' -Database app -AccessToken $token
Invoke-DbaXQuery -Server $sql -Query 'SELECT SUSER_SNAME()' -As SingleValue
```

Uses the access token for sign-in. The token's expiry is read from the token.

### EXAMPLE 3
```powershell
PS> New-DbaXConnection -Server aglistener -Database app -ApplicationIntent ReadOnly -MultiSubnetFailover |
                Invoke-DbaXQuery -Query 'SELECT @@SERVERNAME AS ServerName'
```

Routes the connection to a readable secondary replica and fails over quickly across subnets.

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

### -Database
Database to connect to. When omitted, the database named by a connection string is used, or master.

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

### -Server
One or more SQL Server instances: names such as sql01, sql01\INSTANCE or sql01,1433, connection strings, or
existing connections to copy and adjust.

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

- `DBAClientX.SqlServerConnectionSettings[]`

## OUTPUTS

- `DBAClientX.SqlServerConnectionSettings`

## RELATED LINKS

- None
