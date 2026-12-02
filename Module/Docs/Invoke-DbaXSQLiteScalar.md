---
external help file: DbaClientX-help.xml
Module Name: DbaClientX
online version: https://github.com/EvotecIT/DbaClientX
schema: 2.0.0
---
# Invoke-DbaXSQLiteScalar
## SYNOPSIS
Executes a scalar SQL query against a SQLite database.

## SYNTAX
### __AllParameterSets
```powershell
Invoke-DbaXSQLiteScalar -Database <string> -Query <string> [-QueryTimeout <int>] [-ReturnType <ReturnType>] [-Parameters <hashtable>] [-WhatIf] [-Confirm] [<CommonParameters>]
```

## DESCRIPTION
Runs a SQL statement and returns the first column of the first row, shaped by ReturnType.

## EXAMPLES

### EXAMPLE 1
```powershell
PS> (Invoke-DbaXSQLiteScalar -Database 'C:\Data\app.db' -Query 'SELECT COUNT(*) FROM users' -ReturnType PSObject).Value
```

Returns the number of rows in the users table.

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

### -ReturnType
Selects the format of the returned value. Defaults to DataRow.

```yaml
Type: ReturnType
Parameter Sets: __AllParameterSets
Aliases: As
Possible values: DataSet, DataTable, DataRow, PSObject, SingleValue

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

- `System.Data.DataRow`
- `System.Data.DataTable`
- `System.Data.DataSet`
- `System.Management.Automation.PSObject`

## RELATED LINKS

- None
