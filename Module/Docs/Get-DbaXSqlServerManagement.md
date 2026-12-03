---
external help file: DbaClientX-help.xml
Module Name: DbaClientX
online version: https://github.com/EvotecIT/DbaClientX
schema: 2.0.0
---
# Get-DbaXSqlServerManagement
## SYNOPSIS
Gets SQL Server-specific management metadata without requiring SQL Server Management Objects.

## SYNTAX
### ConnectionString (Default)
```powershell
Get-DbaXSqlServerManagement [-Type] <DbaXSqlServerManagementType> [-ConnectionString] <string> [-Name <string>] [-Schema <string>] [-Table <string>] [-DestinationSchema <string>] [-DestinationTable <string>] [-RoleName <string>] [-MemberName <string>] [-PrincipalName <string>] [-IncludeDisabled] [-IncludeSystem] [-IncludeAdvanced] [-Username <string>] [-Password <string>] [-Credential <pscredential>] [-AccessToken <Object>] [-TrustServerCertificate] [-ApplicationIntent <ApplicationIntent>] [-MultiSubnetFailover] [-Port <int>] [-ConnectTimeout <int>] [-ApplicationName <string>] [<CommonParameters>]
```

### Server
```powershell
Get-DbaXSqlServerManagement [-Type] <DbaXSqlServerManagementType> [-Server] <SqlServerConnectionSettings[]> [-Database <string>] [-Name <string>] [-Schema <string>] [-Table <string>] [-DestinationSchema <string>] [-DestinationTable <string>] [-RoleName <string>] [-MemberName <string>] [-PrincipalName <string>] [-IncludeDisabled] [-IncludeSystem] [-IncludeAdvanced] [-Username <string>] [-Password <string>] [-Credential <pscredential>] [-AccessToken <Object>] [-TrustServerCertificate] [-ApplicationIntent <ApplicationIntent>] [-MultiSubnetFailover] [-Port <int>] [-ConnectTimeout <int>] [-ApplicationName <string>] [<CommonParameters>]
```

## DESCRIPTION
Returns SQL Server Agent, security, dependency, scripting, copy-plan, export-plan, inventory, instance property, and configuration metadata using native SQL Server catalog queries.

## EXAMPLES

### EXAMPLE 1
```powershell
PS> Get-DbaXSqlServerManagement -Type AgentJob -ConnectionString 'Server=.;Database=msdb;Integrated Security=True;Encrypt=True;TrustServerCertificate=True'
```

Lists SQL Server Agent jobs visible through the supplied connection.

### EXAMPLE 2
```powershell
PS> Get-DbaXSqlServerManagement -Type DatabasePrincipal -ConnectionString 'Server=.;Database=AppDb;Integrated Security=True;Encrypt=True;TrustServerCertificate=True'
```

Lists database principals in the current database.

### EXAMPLE 3
```powershell
PS> $plan = Get-DbaXSqlServerManagement -Type ExportPlan -ConnectionString 'Server=.;Database=AppDb;Integrated Security=True;Encrypt=True;TrustServerCertificate=True'
$plan.Issues
$plan.OrderedScripts | Select-Object Id, ContentFingerprint
```

Captures immutable scripts and database permission metadata. Requires database VIEW DEFINITION and SELECT on sys.sql_expression_dependencies; review issues and limitations before using scripts. Does not execute DDL or create a complete migration or security deployment.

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
Specifies a SQL Server connection string.

```yaml
Type: String
Parameter Sets: ConnectionString
Aliases: None
Possible values:

Required: True
Position: 1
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
Database to read database-level metadata from. When omitted, the connection's database is used.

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

### -DestinationSchema
Destination schema name for table copy plans.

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

### -DestinationTable
Destination table name for table copy plans.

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

### -IncludeAdvanced
Includes advanced SQL Server configuration values.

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

### -IncludeDisabled
Includes disabled SQL Server Agent jobs or schedules where applicable.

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

### -IncludeSystem
Includes system principals where applicable.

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

### -MemberName
Optional member name filter for role membership metadata.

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

### -Name
Optional name filter used by Agent jobs, principals, instance properties, and configurations.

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

### -PrincipalName
Optional grantee principal name filter for permission metadata.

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

### -RoleName
Optional role name filter for role membership metadata.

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

### -Schema
Optional schema filter used by dependency, scripting, and copy-plan metadata.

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
Position: 1
Default value: None
Accept pipeline input: True (ByValue, ByPropertyName)
Accept wildcard characters: False
```

### -Table
Source table name for table copy plans.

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
Selects the SQL Server management metadata type to return.

```yaml
Type: DbaXSqlServerManagementType
Parameter Sets: ConnectionString, Server
Aliases: None
Possible values: AgentJob, AgentJobStep, AgentSchedule, ServerPrincipal, DatabasePrincipal, RoleMembership, Permission, InstanceProperty, Configuration, Dependency, ModuleScript, TableScript, TableCopyPlan, Inventory, ExportPlan

Required: True
Position: 0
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
