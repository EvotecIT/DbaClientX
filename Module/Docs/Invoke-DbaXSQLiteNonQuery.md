---
external help file: DbaClientX-help.xml
Module Name: DbaClientX
online version: https://github.com/EvotecIT/DbaClientX
schema: 2.0.0
---
# Invoke-DbaXSQLiteNonQuery
## SYNOPSIS
Executes a SQL command against a SQLite database and returns the number of affected rows.

## SYNTAX
### __AllParameterSets
```powershell
Invoke-DbaXSQLiteNonQuery -Database <string> -Query <string> [-QueryTimeout <int>] [-Parameters <hashtable>] [-WhatIf] [-Confirm] [<CommonParameters>]
```

## DESCRIPTION
Use it for INSERT, UPDATE, DELETE and schema changes; the database file is created when it does not exist.

## EXAMPLES

### EXAMPLE 1
```powershell
PS> Invoke-DbaXSQLiteNonQuery -Database 'C:\Data\app.db' -Query 'CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, name TEXT)'
            Invoke-DbaXSQLiteNonQuery -Database 'C:\Data\app.db' -Query 'INSERT INTO users (name) VALUES (@name)' -Parameters @{ name = 'Ada' }
```

Returns 0 for the CREATE TABLE statement and 1 for the inserted row.

## PARAMETERS

### -Database
Path to the SQLite database file.

```yaml
Type: String
Parameter Sets: __AllParameterSets
Aliases: None
Possible values:

Required: True
Position: named
Default value: None
Accept pipeline input: False
Accept wildcard characters: False
```

### -Parameters
Provides parameters for the SQL command.

```yaml
Type: Hashtable
Parameter Sets: __AllParameterSets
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
Parameter Sets: __AllParameterSets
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

- `System.Int32`

## RELATED LINKS

- None
