---
external help file: DbaClientX-help.xml
Module Name: DbaClientX
online version: https://github.com/EvotecIT/DbaClientX
schema: 2.0.0
---
# Get-DbaXMetadata
## SYNOPSIS
Gets database metadata without requiring SQL Server Management Objects.

## SYNTAX
### ConnectionString (Default)
```powershell
Get-DbaXMetadata [-Provider] <DbaXProvider> [-Type] <DbaXMetadataType> [-ConnectionString] <string> [-Schema <string>] [-Table <string>] [-ExcludeViews] [-Pattern <string>] [-Username <string>] [-Password <string>] [-Credential <pscredential>] [-AccessToken <Object>] [-TrustServerCertificate] [-ApplicationIntent <ApplicationIntent>] [-MultiSubnetFailover] [-Port <int>] [-ConnectTimeout <int>] [-ApplicationName <string>] [<CommonParameters>]
```

### Server
```powershell
Get-DbaXMetadata [-Type] <DbaXMetadataType> [-Server] <SqlServerConnectionSettings[]> [-Database <string>] [-Schema <string>] [-Table <string>] [-ExcludeViews] [-Pattern <string>] [-Username <string>] [-Password <string>] [-Credential <pscredential>] [-AccessToken <Object>] [-TrustServerCertificate] [-ApplicationIntent <ApplicationIntent>] [-MultiSubnetFailover] [-Port <int>] [-ConnectTimeout <int>] [-ApplicationName <string>] [<CommonParameters>]
```

## DESCRIPTION
Returns provider-neutral metadata for databases, tables/views, columns, indexes, foreign keys, and routines using native catalog queries from the selected provider.

## EXAMPLES

### EXAMPLE 1
```powershell
PS> Get-DbaXMetadata -Provider SqlServer -Type Table -ConnectionString 'Server=.;Database=master;Integrated Security=True;Encrypt=True;TrustServerCertificate=True'
```

Lists tables and views visible through the supplied SQL Server connection.

### EXAMPLE 2
```powershell
PS> Get-DbaXMetadata -Provider SQLite -Type Column -ConnectionString '.\app.db' -Table Users
```

Returns column metadata for the Users table in the SQLite database file.

### EXAMPLE 3
```powershell
PS> Get-DbaXMetadata -Type Routine -Server sql01, sql02 -Database AppDb -Pattern 'Orders' |
                Select-Object SqlInstance, Schema, Name, Kind
```

Searches routine names and definitions on both servers. The same search works for every provider.

### EXAMPLE 4
```powershell
PS> Get-DbaXMetadata -Provider PostgreSql -Type Column -ConnectionString $cs -Pattern 'email'
```

Returns every column with email in its name, in any table.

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
Specifies a provider connection string, or a SQLite database path when Provider is SQLite.

```yaml
Type: String
Parameter Sets: ConnectionString
Aliases: None
Possible values:

Required: True
Position: 2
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
Database to read. When omitted, the connection's database is used, or master.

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

### -ExcludeViews
Excludes views when requesting table metadata.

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

### -Pattern
Finds routines whose name or definition, or columns whose name, matches this regular expression, ignoring case.
Plain text matches anywhere. Only for -Type Routine and -Type Column.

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

### -Provider
Specifies the database provider.

```yaml
Type: DbaXProvider
Parameter Sets: ConnectionString
Aliases: None
Possible values: SqlServer, PostgreSql, MySql, Oracle, SQLite

Required: True
Position: 0
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -Schema
Optional schema or owner filter where the selected provider supports schemas.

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

### -Server
One or more SQL Server instances: names, connection strings, or connections from New-DbaXConnection. Results
carry a SqlInstance property naming their server.

```yaml
Type: SqlServerConnectionSettings[]
Parameter Sets: Server
Aliases: SqlInstance, Instance, DBServer
Possible values:

Required: True
Position: 2
Default value: None
Accept pipeline input: True (ByValue, ByPropertyName)
Accept wildcard characters: False
```

### -Table
Optional table filter for column, index, and foreign key metadata.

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

### -Type
Selects the metadata type to return.

```yaml
Type: DbaXMetadataType
Parameter Sets: ConnectionString, Server
Aliases: None
Possible values: Database, Table, Column, Index, ForeignKey, Routine

Required: True
Position: 1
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

### CommonParameters
This cmdlet supports the common parameters: -Debug, -ErrorAction, -ErrorVariable, -InformationAction, -InformationVariable, -OutVariable, -OutBuffer, -PipelineVariable, -Verbose, -WarningAction, and -WarningVariable. For more information, see [about_CommonParameters](http://go.microsoft.com/fwlink/?LinkID=113216).

## INPUTS

- `None`

## OUTPUTS

- `None`

## RELATED LINKS

- None
