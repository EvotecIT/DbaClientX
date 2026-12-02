---
external help file: DbaClientX-help.xml
Module Name: DbaClientX
online version: https://github.com/EvotecIT/DbaClientX
schema: 2.0.0
---
# Invoke-DbaXNonQuery
## SYNOPSIS
Executes a non-query SQL command against SQL Server.

## SYNTAX
### DefaultCredentials (Default)
```powershell
Invoke-DbaXNonQuery -Server <SqlServerConnectionSettings[]> -Query <string> [-Database <string>] [-QueryTimeout <int>] [-Parameters <hashtable>] [-Username <string>] [-Password <string>] [-Credential <pscredential>] [-AccessToken <Object>] [-TrustServerCertificate] [-ApplicationIntent <ApplicationIntent>] [-MultiSubnetFailover] [-Port <int>] [-ConnectTimeout <int>] [-ApplicationName <string>] [-WhatIf] [-Confirm] [<CommonParameters>]
```

### File
```powershell
Invoke-DbaXNonQuery -Server <SqlServerConnectionSettings[]> -InputFile <string[]> [-Database <string>] [-QueryTimeout <int>] [-Parameters <hashtable>] [-Username <string>] [-Password <string>] [-Credential <pscredential>] [-AccessToken <Object>] [-TrustServerCertificate] [-ApplicationIntent <ApplicationIntent>] [-MultiSubnetFailover] [-Port <int>] [-ConnectTimeout <int>] [-ApplicationName <string>] [-WhatIf] [-Confirm] [<CommonParameters>]
```

## DESCRIPTION
Runs an SQL statement such as INSERT, UPDATE, or DELETE and returns the number of affected rows.

Supports SQL authentication or integrated security based on provided credentials.

## EXAMPLES

### EXAMPLE 1
```powershell
PS> $sql = @'
             CREATE TABLE #DbaClientXDemo
             (
                 Id int NOT NULL,
                 Name nvarchar(50) NOT NULL
             );

             INSERT INTO #DbaClientXDemo (Id, Name)
             VALUES (1, N'Alpha'), (2, N'Beta');
             '@

             Invoke-DbaXNonQuery -Server 'localhost' -Database 'master' -TrustServerCertificate -Query $sql
```

Executes a multi-line command and returns the number of affected rows.

### EXAMPLE 2
```powershell
PS> $credential = Get-Credential 'app_writer'
Invoke-DbaXNonQuery -Server 'sql01' -Database 'app' -Query 'UPDATE dbo.Users SET LastSeenUtc = SYSUTCDATETIME() WHERE Id = @Id' -Credential $credential -Parameters @{ Id = 42 }
```

Executes the statement using the supplied credentials.

## PARAMETERS

### -AccessToken
Microsoft Entra ID access token for Azure SQL, Managed Instance or Fabric. Takes a string, a SecureString,
or the output of Get-AzAccessToken. The token must be for the https://database.windows.net/ resource.

```yaml
Type: Object
Parameter Sets: DefaultCredentials, File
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
Parameter Sets: DefaultCredentials, File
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
Parameter Sets: DefaultCredentials, File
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
Parameter Sets: DefaultCredentials, File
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
Parameter Sets: DefaultCredentials, File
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
Parameter Sets: DefaultCredentials, File
Aliases: None
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -InputFile
Script files to run, such as deployment scripts saved from SQL Server Management Studio. Lines with only GO
separate batches, as they do for -Query.

```yaml
Type: String[]
Parameter Sets: File
Aliases: File, FilePath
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
Parameter Sets: DefaultCredentials, File
Aliases: None
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -Parameters
Provides parameters for the SQL command.

```yaml
Type: Hashtable
Parameter Sets: DefaultCredentials, File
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
Parameter Sets: DefaultCredentials, File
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
Parameter Sets: DefaultCredentials, File
Aliases: None
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -Query
The SQL command to execute.

```yaml
Type: String
Parameter Sets: DefaultCredentials
Aliases: None
Possible values:

Required: True
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -QueryTimeout
Sets the command timeout in seconds. Specify 0 for no timeout.

```yaml
Type: Int32
Parameter Sets: DefaultCredentials, File
Aliases: None
Possible values:

Required: False
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -Server
Specifies one or more SQL Server instances: names, connection strings, or connections from New-DbaXConnection.

```yaml
Type: SqlServerConnectionSettings[]
Parameter Sets: DefaultCredentials, File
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
Parameter Sets: DefaultCredentials, File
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
Parameter Sets: DefaultCredentials, File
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

- [Using SqlClient](https://learn.microsoft.com/dotnet/framework/data/adonet/using-sqlclient)
- [Project documentation](https://github.com/EvotecIT/DbaClientX)

## NOTES

### Note

Use caution with destructive statements; the cmdlet respects -WhatIf and -Confirm.
