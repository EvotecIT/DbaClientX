Import-Module "$PSScriptRoot/../DbaClientX.psd1" -Force

if (-not ('DbaXTestDataRecord' -as [type])) {
    $referencedAssemblies = if ($PSVersionTable.PSEdition -eq 'Core') { @('System.Data.Common') } else { @('System.Data', 'System.Xml') }
    Add-Type -ReferencedAssemblies $referencedAssemblies -TypeDefinition @'
using System;
using System.Data;

public sealed class DbaXTestDataRecord : IDataRecord
{
    private readonly string[] _names;
    private readonly Type[] _types;
    private readonly object[] _values;

    public DbaXTestDataRecord(string[] names, object[] values)
    {
        _names = names;
        _values = values;
        _types = new Type[values.Length];
        for (int index = 0; index < values.Length; index++)
        {
            _types[index] = values[index] == null || values[index] == DBNull.Value
                ? typeof(object)
                : values[index].GetType();
        }
    }

    public object this[int i] { get { return GetValue(i); } }

    public object this[string name] { get { return GetValue(GetOrdinal(name)); } }

    public int FieldCount { get { return _values.Length; } }

    public bool GetBoolean(int i) { return Convert.ToBoolean(GetValue(i)); }

    public byte GetByte(int i) { return Convert.ToByte(GetValue(i)); }

    public long GetBytes(int i, long fieldOffset, byte[] buffer, int bufferoffset, int length) { throw new NotSupportedException(); }

    public char GetChar(int i) { return Convert.ToChar(GetValue(i)); }

    public long GetChars(int i, long fieldoffset, char[] buffer, int bufferoffset, int length) { throw new NotSupportedException(); }

    public IDataReader GetData(int i) { throw new NotSupportedException(); }

    public string GetDataTypeName(int i) { return GetFieldType(i).Name; }

    public DateTime GetDateTime(int i) { return Convert.ToDateTime(GetValue(i)); }

    public decimal GetDecimal(int i) { return Convert.ToDecimal(GetValue(i)); }

    public double GetDouble(int i) { return Convert.ToDouble(GetValue(i)); }

    public Type GetFieldType(int i) { return _types[i]; }

    public float GetFloat(int i) { return Convert.ToSingle(GetValue(i)); }

    public Guid GetGuid(int i) { return (Guid)GetValue(i); }

    public short GetInt16(int i) { return Convert.ToInt16(GetValue(i)); }

    public int GetInt32(int i) { return Convert.ToInt32(GetValue(i)); }

    public long GetInt64(int i) { return Convert.ToInt64(GetValue(i)); }

    public string GetName(int i) { return _names[i]; }

    public int GetOrdinal(string name)
    {
        for (int index = 0; index < _names.Length; index++)
        {
            if (string.Equals(_names[index], name, StringComparison.OrdinalIgnoreCase))
            {
                return index;
            }
        }

        return -1;
    }

    public string GetString(int i) { return Convert.ToString(GetValue(i)); }

    public object GetValue(int i) { return _values[i]; }

    public int GetValues(object[] values)
    {
        var count = Math.Min(values.Length, _values.Length);
        Array.Copy(_values, values, count);
        return count;
    }

    public bool IsDBNull(int i)
    {
        return _values[i] == null || _values[i] == DBNull.Value;
    }
}

public sealed class DbaXTestDataReader : IDataReader
{
    private readonly string[] _names;
    private readonly Type[] _types;
    private readonly object[][] _rows;
    private int _index = -1;
    private bool _closed;

    public DbaXTestDataReader(string[] names, Type[] types, object[][] rows)
    {
        _names = names;
        _types = types;
        _rows = rows;
    }

    public object this[int i] { get { return GetValue(i); } }

    public object this[string name] { get { return GetValue(GetOrdinal(name)); } }

    public int Depth { get { return 0; } }

    public bool IsClosed { get { return _closed; } }

    public int RecordsAffected { get { return -1; } }

    public int FieldCount { get { return _names.Length; } }

    public int SchemaTableCallCount { get; private set; }

    public void Close() { _closed = true; }

    public void Dispose() { Close(); }

    public bool GetBoolean(int i) { return Convert.ToBoolean(GetValue(i)); }

    public byte GetByte(int i) { return Convert.ToByte(GetValue(i)); }

    public long GetBytes(int i, long fieldOffset, byte[] buffer, int bufferoffset, int length) { throw new NotSupportedException(); }

    public char GetChar(int i) { return Convert.ToChar(GetValue(i)); }

    public long GetChars(int i, long fieldoffset, char[] buffer, int bufferoffset, int length) { throw new NotSupportedException(); }

    public IDataReader GetData(int i) { throw new NotSupportedException(); }

    public string GetDataTypeName(int i) { return GetFieldType(i).Name; }

    public DateTime GetDateTime(int i) { return Convert.ToDateTime(GetValue(i)); }

    public decimal GetDecimal(int i) { return Convert.ToDecimal(GetValue(i)); }

    public double GetDouble(int i) { return Convert.ToDouble(GetValue(i)); }

    public Type GetFieldType(int i) { return _types[i]; }

    public float GetFloat(int i) { return Convert.ToSingle(GetValue(i)); }

    public Guid GetGuid(int i) { return (Guid)GetValue(i); }

    public short GetInt16(int i) { return Convert.ToInt16(GetValue(i)); }

    public int GetInt32(int i) { return Convert.ToInt32(GetValue(i)); }

    public long GetInt64(int i) { return Convert.ToInt64(GetValue(i)); }

    public string GetName(int i) { return _names[i]; }

    public int GetOrdinal(string name)
    {
        for (int index = 0; index < _names.Length; index++)
        {
            if (string.Equals(_names[index], name, StringComparison.OrdinalIgnoreCase))
            {
                return index;
            }
        }

        return -1;
    }

    public DataTable GetSchemaTable()
    {
        SchemaTableCallCount++;
        var schema = new DataTable();
        schema.Columns.Add("ColumnName", typeof(string));
        schema.Columns.Add("ColumnOrdinal", typeof(int));
        schema.Columns.Add("DataType", typeof(Type));
        schema.Columns.Add("AllowDBNull", typeof(bool));
        schema.Columns.Add("ColumnSize", typeof(int));
        for (int index = 0; index < _names.Length; index++)
        {
            schema.Rows.Add(_names[index], index, _types[index], true, _types[index] == typeof(string) ? 4000 : 0);
        }

        return schema;
    }

    public string GetString(int i) { return Convert.ToString(GetValue(i)); }

    public object GetValue(int i) { return _rows[_index][i]; }

    public int GetValues(object[] values)
    {
        var count = Math.Min(values.Length, _names.Length);
        Array.Copy(_rows[_index], values, count);
        return count;
    }

    public bool IsDBNull(int i)
    {
        var value = GetValue(i);
        return value == null || value == DBNull.Value;
    }

    public bool NextResult() { return false; }

    public bool Read()
    {
        if (_index + 1 >= _rows.Length)
        {
            return false;
        }

        _index++;
        return true;
    }
}
'@
}

describe 'Write-DbaXTableData cmdlet' {
    It 'writes command output from a hashtable row as SQLite text' {
        $database = Join-Path $TestDrive 'bulk-parameters.db'
        $date = [datetime]::new(2026, 12, 7)
        $null = Invoke-DbaXSQLiteNonQuery -Database $database -Query 'CREATE TABLE TestData (Stamp TEXT)'

        @{ Stamp = (Get-Date -Date $date -Format 'yyyyMMdd') } |
            Write-DbaXTableData -Provider SQLite -ConnectionString "Data Source=$database;Pooling=False" -DestinationTable TestData -ErrorAction Stop

        $row = Invoke-DbaXSQLite -Database $database -Query 'SELECT Stamp, typeof(Stamp) AS StorageType FROM TestData'
        $row.Stamp | Should -BeExactly $date.ToString('yyyyMMdd')
        $row.StorageType | Should -BeExactly 'text'
    }

    It 'writes wrapped DataTable <Version> cells and preserves pending caller edits' -ForEach @(
        @{ Version = 'current' }
        @{ Version = 'proposed' }
    ) {
        $database = Join-Path $TestDrive "bulk-datatable-$Version.db"
        $date = [datetime]::new(2026, 12, 8)
        $stamp = Get-Date -Date $date -Format 'yyyyMMdd'
        $source = [System.Data.DataTable]::new()
        $column = $source.Columns.Add('Stamp', [object])
        $null = $source.Columns.Add('Id', [int])
        if ($Version -eq 'current') {
            $null = $source.Rows.Add([object[]]@($stamp, 1))
        } else {
            $edited = $source.Rows.Add([object[]]@('before', 1))
            $edited.BeginEdit()
            $edited['Stamp'] = $stamp
        }

        $pending = $source.Rows.Add([object[]]@('before', 2))
        $pending.BeginEdit()
        $pending['Stamp'] = 'pending'
        $pending['Id'] = 3
        $column.ReadOnly = $true
        $null = Invoke-DbaXSQLiteNonQuery -Database $database -Query 'CREATE TABLE TestData (Stamp TEXT, Id INTEGER)'

        Write-DbaXTableData -Provider SQLite -ConnectionString "Data Source=$database;Pooling=False" -DestinationTable TestData -InputObject $source -ErrorAction Stop

        $rows = @(Invoke-DbaXSQLite -Database $database -Query 'SELECT Stamp, Id FROM TestData ORDER BY Id')
        $rows.Count | Should -Be 2
        $rows[0].Stamp | Should -BeExactly $date.ToString('yyyyMMdd')
        $rows[1].Stamp | Should -BeExactly 'pending'
        $rows[1].Id | Should -Be 3
        ($source.Rows[0].ItemArray[0] -is [psobject]) | Should -BeTrue
        $pending['Id', [System.Data.DataRowVersion]::Current] | Should -Be 2
        $pending['Id', [System.Data.DataRowVersion]::Proposed] | Should -Be 3
        $column.ReadOnly | Should -BeTrue
    }

    it 'is exported' {
        Get-Command Write-DbaXTableData | Should -Not -BeNullOrEmpty
    }

    it 'supports provider routing parameters' {
        $parameters = (Get-Command Write-DbaXTableData).Parameters.Keys
        $parameters | Should -Contain 'Provider'
        $parameters | Should -Contain 'ConnectionString'
        $parameters | Should -Contain 'DestinationTable'
        $parameters | Should -Contain 'BatchSize'
        $parameters | Should -Contain 'BulkCopyTimeout'
        $parameters | Should -Contain 'ColumnMap'
        $parameters | Should -Contain 'TableLock'
        $parameters | Should -Contain 'CheckConstraints'
        $parameters | Should -Contain 'FireTriggers'
        $parameters | Should -Contain 'KeepIdentity'
        $parameters | Should -Contain 'KeepNulls'
        $parameters | Should -Contain 'AutoCreateTable'
        $parameters | Should -Contain 'NotifyAfter'
        $parameters | Should -Contain 'PassThru'
    }

    it 'passes DataTable input to the provider bulk layer' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastBulkInsert = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $table)
            $script:lastBulkInsert = [pscustomobject]@{
                Provider = $cmdlet.Provider.ToString()
                DestinationTable = $cmdlet.DestinationTable
                BatchSize = $cmdlet.BatchSize
                BulkCopyTimeout = $cmdlet.BulkCopyTimeout
                Rows = $table.Rows.Count
                FirstValue = $table.Rows[0]['Name']
            }
        })

        try {
            $table = [System.Data.DataTable]::new('Input')
            $null = $table.Columns.Add('Name', [string])
            $row = $table.NewRow()
            $row['Name'] = 'Alpha'
            $table.Rows.Add($row)

            $result = $table | Write-DbaXTableData -Provider SqlServer -ConnectionString 'Server=s;Database=db;Encrypt=True' -DestinationTable dbo.Import -BatchSize 100 -BulkCopyTimeout 30 -PassThru

            $script:lastBulkInsert.Provider | Should -Be 'SqlServer'
            $script:lastBulkInsert.DestinationTable | Should -Be 'dbo.Import'
            $script:lastBulkInsert.BatchSize | Should -Be 100
            $script:lastBulkInsert.BulkCopyTimeout | Should -Be 30
            $script:lastBulkInsert.Rows | Should -Be 1
            $script:lastBulkInsert.FirstValue | Should -Be 'Alpha'
            $result.Rows | Should -Be 1
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastBulkInsert = $null
        }
    }

    it 'passes explicit DataTable input to the provider bulk layer' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastBulkTable = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $table)
            $script:lastBulkTable = $table
        })

        try {
            $table = [System.Data.DataTable]::new('Input')
            $null = $table.Columns.Add('Name', [string])
            $row = $table.NewRow()
            $row['Name'] = 'Alpha'
            $table.Rows.Add($row)

            Write-DbaXTableData -Provider SqlServer -ConnectionString 'Server=s;Database=db;Encrypt=True' -DestinationTable dbo.Import -InputObject $table | Out-Null

            $script:lastBulkTable.Rows.Count | Should -Be 1
            $script:lastBulkTable.Columns['Name'] | Should -Not -BeNullOrEmpty
            $script:lastBulkTable.Rows[0]['Name'] | Should -Be 'Alpha'
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastBulkTable = $null
        }
    }

    it 'streams single SQL Server IDataReader input to the provider bulk layer' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastReaderInsert = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $reader, $options)
            $null = $reader.GetSchemaTable()
            $null = $reader.GetSchemaTable()
            $rows = 0
            $firstName = $null
            while ($reader.Read()) {
                if ($null -eq $firstName) {
                    $firstName = $reader.GetValue(1)
                }
                $rows++
            }

            $script:lastReaderInsert = [pscustomobject]@{
                Provider = $cmdlet.Provider.ToString()
                DestinationTable = $cmdlet.DestinationTable
                BatchSize = $cmdlet.BatchSize
                BulkCopyTimeout = $cmdlet.BulkCopyTimeout
                ReaderType = $reader.GetType().FullName
                FieldCount = $reader.FieldCount
                Rows = $rows
                FirstName = $firstName
                MappedName = $options.ColumnMappings['Name']
            }
        })

        try {
            $reader = [DbaXTestDataReader]::new(
                [string[]]@('Id', 'Name'),
                [type[]]@([int], [string]),
                [object[][]]@(
                    [object[]]@(1, 'Alpha'),
                    [object[]]@(2, 'Beta')
                ))

            $result = Write-DbaXTableData `
                -Provider SqlServer `
                -ConnectionString 'Server=s;Database=db;Encrypt=True' `
                -DestinationTable dbo.Import `
                -InputObject (, $reader) `
                -ColumnMap @{ Name = 'DisplayName' } `
                -BatchSize 100 `
                -BulkCopyTimeout 30 `
                -PassThru

            $script:lastReaderInsert.Provider | Should -Be 'SqlServer'
            $script:lastReaderInsert.DestinationTable | Should -Be 'dbo.Import'
            $script:lastReaderInsert.BatchSize | Should -Be 100
            $script:lastReaderInsert.BulkCopyTimeout | Should -Be 30
            $script:lastReaderInsert.ReaderType | Should -Be 'DBAClientX.PowerShell.CountingDataReader'
            $script:lastReaderInsert.FieldCount | Should -Be 2
            $script:lastReaderInsert.Rows | Should -Be 2
            $script:lastReaderInsert.FirstName | Should -Be 'Alpha'
            $script:lastReaderInsert.MappedName | Should -Be 'DisplayName'
            $result.Rows | Should -Be 2
            $reader.SchemaTableCallCount | Should -Be 1
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastReaderInsert = $null
        }
    }

    it 'streams single SQL Server IDataReader input without counting wrapper when PassThru is not requested' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastReaderType = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $reader, $options)
            $script:lastReaderType = $reader.GetType().FullName
            while ($reader.Read()) { }
        })

        try {
            $reader = [DbaXTestDataReader]::new(
                [string[]]@('Id', 'Name'),
                [type[]]@([int], [string]),
                [object[][]]@(
                    [object[]]@(1, 'Alpha'),
                    [object[]]@(2, 'Beta')
                ))

            Write-DbaXTableData `
                -Provider SqlServer `
                -ConnectionString 'Server=s;Database=db;Encrypt=True' `
                -DestinationTable dbo.Import `
                -InputObject (, $reader)

            $script:lastReaderType | Should -Be 'DbaXTestDataReader'
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastReaderType = $null
        }
    }

    it 'allows MySQL local infile for provider bulk writes without skipping validation' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastBulkInsert = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $table)
            $script:lastBulkInsert = [pscustomobject]@{
                Provider = $cmdlet.Provider.ToString()
                Rows = $table.Rows.Count
            }
        })

        try {
            $table = [System.Data.DataTable]::new('Input')
            $null = $table.Columns.Add('Name', [string])
            $row = $table.NewRow()
            $row['Name'] = 'Alpha'
            $table.Rows.Add($row)

            $connectionString = 'Server=dbhost;Database=app;User ID=user;Password=password;SslMode=Required;AllowLoadLocalInfile=true'
            $table | Write-DbaXTableData -Provider MySql -ConnectionString $connectionString -DestinationTable Import | Out-Null

            $script:lastBulkInsert.Provider | Should -Be 'MySql'
            $script:lastBulkInsert.Rows | Should -Be 1
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastBulkInsert = $null
        }
    }

    it 'keeps MySQL local infile validation from bypassing required settings' {
        $table = [System.Data.DataTable]::new('Input')
        $null = $table.Columns.Add('Name', [string])
        $row = $table.NewRow()
        $row['Name'] = 'Alpha'
        $table.Rows.Add($row)

        {
            $table | Write-DbaXTableData `
                -Provider MySql `
                -ConnectionString 'AllowLoadLocalInfile=true' `
                -DestinationTable Import `
                -ErrorAction Stop
        } | Should -Throw -ExpectedMessage '*Server*'
    }

    it 'rejects MySQL provider bulk writes when local infile is not enabled' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:bulkInsertReached = $false
        $prop.SetValue($null, [scriptblock]{
            $script:bulkInsertReached = $true
        })

        try {
            $table = [System.Data.DataTable]::new('Input')
            $null = $table.Columns.Add('Name', [string])
            $row = $table.NewRow()
            $row['Name'] = 'Alpha'
            $table.Rows.Add($row)

            {
                $table | Write-DbaXTableData `
                    -Provider MySql `
                    -ConnectionString 'Server=dbhost;Database=app;User ID=user;Password=password;SslMode=Required' `
                    -DestinationTable Import `
                    -ErrorAction Stop
            } | Should -Throw -ExpectedMessage '*AllowLoadLocalInfile=true*'

            $script:bulkInsertReached | Should -BeFalse
        } finally {
            $prop.SetValue($null, $orig)
            $script:bulkInsertReached = $null
        }
    }

    it 'normalizes PostgreSQL object columns before provider bulk writes' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastBulkTable = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $table)
            $script:lastBulkTable = $table
        })

        try {
            [pscustomobject]@{
                Id = 1
                DisplayName = 'Alpha'
            } | Write-DbaXTableData `
                -Provider PostgreSql `
                -ConnectionString 'Host=localhost;Database=app;Username=user;Password=password;SslMode=Require' `
                -DestinationTable public.ImportData | Out-Null

            $columnNames = @($script:lastBulkTable.Columns | ForEach-Object ColumnName)
            $columnNames | Should -Contain 'id'
            $columnNames | Should -Contain 'displayname'
            @($columnNames | Where-Object { $_ -ceq 'DisplayName' }) | Should -BeNullOrEmpty
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastBulkTable = $null
        }
    }

    it 'passes SQL Server bulk options to the provider bulk layer' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastBulkOptions = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $table, $options)
            $script:lastBulkOptions = $options
        })

        try {
            $table = [System.Data.DataTable]::new('Input')
            $null = $table.Columns.Add('Name', [string])
            $row = $table.NewRow()
            $row['Name'] = 'Alpha'
            $table.Rows.Add($row)

            $table | Write-DbaXTableData `
                -Provider SqlServer `
                -ConnectionString 'Server=s;Database=db;Encrypt=True' `
                -DestinationTable dbo.Import `
                -ColumnMap @{ Name = 'DisplayName' } `
                -TableLock `
                -KeepIdentity `
                -KeepNulls `
                -AutoCreateTable `
                -NotifyAfter 10 | Out-Null

            $script:lastBulkOptions | Should -Not -BeNullOrEmpty
            $script:lastBulkOptions.ColumnMappings['Name'] | Should -Be 'DisplayName'
            $script:lastBulkOptions.AutoCreateTable | Should -BeTrue
            $script:lastBulkOptions.NotifyAfter | Should -Be 10
            $bulkCopyOptionNames = $script:lastBulkOptions.BulkCopyOptions.ToString() -split ',\s*'
            $bulkCopyOptionNames | Should -Contain 'TableLock'
            $bulkCopyOptionNames | Should -Contain 'KeepIdentity'
            $bulkCopyOptionNames | Should -Contain 'KeepNulls'
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastBulkOptions = $null
        }
    }

    it 'preserves case-sensitive SQL Server column map entries' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastBulkOptions = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $table, $options)
            $script:lastBulkOptions = $options
        })

        try {
            $table = [System.Data.DataTable]::new('Input')
            $null = $table.Columns.Add('Name', [string])
            $null = $table.Columns.Add('name', [string])
            $row = $table.NewRow()
            $row['Name'] = 'Alpha'
            $row['name'] = 'Beta'
            $table.Rows.Add($row)

            $columnMap = [hashtable]::new([StringComparer]::Ordinal)
            $columnMap['Name'] = 'DisplayName'
            $columnMap['name'] = 'displayname'

            $table | Write-DbaXTableData `
                -Provider SqlServer `
                -ConnectionString 'Server=s;Database=db;Encrypt=True' `
                -DestinationTable dbo.Import `
                -ColumnMap $columnMap | Out-Null

            $script:lastBulkOptions | Should -Not -BeNullOrEmpty
            $script:lastBulkOptions.ColumnMappings.Count | Should -Be 2
            $script:lastBulkOptions.ColumnMappings['Name'] | Should -Be 'DisplayName'
            $script:lastBulkOptions.ColumnMappings['name'] | Should -Be 'displayname'
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastBulkOptions = $null
        }
    }

    it 'converts object pipeline input to a DataTable' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastBulkTable = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $table)
            $script:lastBulkTable = $table
        })

        try {
            [pscustomobject]@{ Id = 1; Name = 'Alpha' },
            [pscustomobject]@{ Id = 2; Name = 'Beta' } |
                Write-DbaXTableData -Provider SQLite -ConnectionString 'Data Source=C:\Temp\bulk-test.db' -DestinationTable Import | Out-Null

            $script:lastBulkTable.Rows.Count | Should -Be 2
            $script:lastBulkTable.Columns['Id'] | Should -Not -BeNullOrEmpty
            $script:lastBulkTable.Columns['Name'] | Should -Not -BeNullOrEmpty
            $script:lastBulkTable.Rows[0]['Id'].GetType().FullName | Should -Be 'System.Int32'
            $script:lastBulkTable.Rows[1]['Name'] | Should -Be 'Beta'
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastBulkTable = $null
        }
    }

    it 'infers object pipeline column types for SQL Server auto-create' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastBulkTable = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $table)
            $script:lastBulkTable = $table
        })

        try {
            [pscustomobject]@{
                Id = 1
                Amount = [decimal]'12.34'
                CreatedUtc = [datetime]'2026-06-26T09:00:00Z'
            } | Write-DbaXTableData `
                -Provider SqlServer `
                -ConnectionString 'Server=s;Database=db;Encrypt=True' `
                -DestinationTable dbo.Import `
                -AutoCreateTable | Out-Null

            $script:lastBulkTable.Columns['Id'].DataType.FullName | Should -Be 'System.Int32'
            $script:lastBulkTable.Columns['Amount'].DataType.FullName | Should -Be 'System.Decimal'
            $script:lastBulkTable.Columns['CreatedUtc'].DataType.FullName | Should -Be 'System.DateTime'
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastBulkTable = $null
        }
    }

    it 'treats an empty pipeline as a no-op' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:bulkCalls = 0
        $prop.SetValue($null, [scriptblock]{
            $script:bulkCalls++
        })

        try {
            $table = [System.Data.DataTable]::new('Input')
            $null = $table.Columns.Add('Name', [string])

            $result = $table | Write-DbaXTableData -Provider SqlServer -ConnectionString 'Server=s;Database=db;Encrypt=True' -DestinationTable dbo.Import -PassThru

            $script:bulkCalls | Should -Be 0
            $result.Rows | Should -Be 0
        } finally {
            $prop.SetValue($null, $orig)
            $script:bulkCalls = 0
        }
    }

    it 'passes zero-row DataTable input to SQL Server auto-create' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastBulkInsert = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $table, $options)
            $script:lastBulkInsert = [pscustomobject]@{
                Rows = $table.Rows.Count
                ColumnCount = $table.Columns.Count
                AutoCreateTable = $options.AutoCreateTable
            }
        })

        try {
            $table = [System.Data.DataTable]::new('Input')
            $null = $table.Columns.Add('Name', [string])

            $result = Write-DbaXTableData -Provider SqlServer -ConnectionString 'Server=s;Database=db;Encrypt=True' -DestinationTable dbo.Import -InputObject $table -AutoCreateTable -PassThru

            $script:lastBulkInsert.Rows | Should -Be 0
            $script:lastBulkInsert.ColumnCount | Should -Be 1
            $script:lastBulkInsert.AutoCreateTable | Should -BeTrue
            $result.Rows | Should -Be 0
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastBulkInsert = $null
        }
    }

    it 'treats explicit empty collections as a no-op' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:bulkCalls = 0
        $prop.SetValue($null, [scriptblock]{
            $script:bulkCalls++
        })

        try {
            $result = Write-DbaXTableData -Provider SqlServer -ConnectionString 'Server=s;Database=db;Encrypt=True' -DestinationTable dbo.Import -InputObject @() -PassThru

            $script:bulkCalls | Should -Be 0
            $result.Rows | Should -Be 0
        } finally {
            $prop.SetValue($null, $orig)
            $script:bulkCalls = 0
        }
    }

    it 'merges compatible DataRow input from different tables' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastBulkTable = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $table)
            $script:lastBulkTable = $table
        })

        try {
            $first = [System.Data.DataTable]::new('First')
            $null = $first.Columns.Add('Name', [string])
            $firstRow = $first.NewRow()
            $firstRow['Name'] = 'Alpha'
            $first.Rows.Add($firstRow)

            $second = [System.Data.DataTable]::new('Second')
            $null = $second.Columns.Add('Name', [string])
            $secondRow = $second.NewRow()
            $secondRow['Name'] = 'Beta'
            $second.Rows.Add($secondRow)

            @($first.Rows[0], $second.Rows[0]) |
                Write-DbaXTableData -Provider SqlServer -ConnectionString 'Server=s;Database=db;Encrypt=True' -DestinationTable dbo.Import | Out-Null

            $script:lastBulkTable.Rows.Count | Should -Be 2
            $script:lastBulkTable.Rows[0]['Name'] | Should -Be 'Alpha'
            $script:lastBulkTable.Rows[1]['Name'] | Should -Be 'Beta'
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastBulkTable = $null
        }
    }

    it 'converts DataRowView pipeline input as table rows' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastBulkTable = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $table)
            $script:lastBulkTable = $table
        })

        try {
            $table = [System.Data.DataTable]::new('Input')
            $null = $table.Columns.Add('Name', [string])
            $row = $table.NewRow()
            $row['Name'] = 'Alpha'
            $table.Rows.Add($row)

            $view = [System.Data.DataView]::new($table)
            $view | Write-DbaXTableData -Provider SqlServer -ConnectionString 'Server=s;Database=db;Encrypt=True' -DestinationTable dbo.Import | Out-Null

            $script:lastBulkTable.Rows.Count | Should -Be 1
            $script:lastBulkTable.Columns['Name'] | Should -Not -BeNullOrEmpty
            $script:lastBulkTable.Rows[0]['Name'] | Should -Be 'Alpha'
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastBulkTable = $null
        }
    }

    it 'converts IDataRecord pipeline input as table rows' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastBulkTable = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $table)
            $script:lastBulkTable = $table
        })

        try {
            $table = [System.Data.DataTable]::new('Input')
            $null = $table.Columns.Add('Name', [string])
            $row = $table.NewRow()
            $row['Name'] = 'Alpha'
            $table.Rows.Add($row)

            $reader = $table.CreateDataReader()
            $reader | Write-DbaXTableData -Provider SqlServer -ConnectionString 'Server=s;Database=db;Encrypt=True' -DestinationTable dbo.Import | Out-Null

            $script:lastBulkTable.Rows.Count | Should -Be 1
            $script:lastBulkTable.Columns['Name'] | Should -Not -BeNullOrEmpty
            $script:lastBulkTable.Rows[0]['Name'] | Should -Be 'Alpha'
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastBulkTable = $null
        }
    }

    it 'keeps duplicate IDataRecord field names unique' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastBulkTable = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $table)
            $script:lastBulkTable = $table
        })

        try {
            $record = [DbaXTestDataRecord]::new(
                [string[]]@('Id', 'Id'),
                [object[]]@(1, 2))

            $record | Write-DbaXTableData -Provider SqlServer -ConnectionString 'Server=s;Database=db;Encrypt=True' -DestinationTable dbo.Import | Out-Null

            $script:lastBulkTable.Columns['Id'] | Should -Not -BeNullOrEmpty
            $script:lastBulkTable.Columns['Id_2'] | Should -Not -BeNullOrEmpty
            $script:lastBulkTable.Rows[0]['Id'] | Should -Be 1
            $script:lastBulkTable.Rows[0]['Id_2'] | Should -Be 2
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastBulkTable = $null
        }
    }

    it 'rejects incompatible IDataRecord schemas' {
        $first = [DbaXTestDataRecord]::new(
            [string[]]@('Id', 'Name'),
            [object[]]@(1, 'Alpha'))
        $second = [DbaXTestDataRecord]::new(
            [string[]]@('Id', 'DisplayName'),
            [object[]]@(2, 'Beta'))

        {
            @($first, $second) |
                Write-DbaXTableData -Provider SqlServer -ConnectionString 'Server=s;Database=db;Encrypt=True' -DestinationTable dbo.Import -ErrorAction Stop
        } | Should -Throw
    }

    it 'preserves scalar pipeline input as values' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastBulkTable = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $table)
            $script:lastBulkTable = $table
        })

        try {
            'Alpha', 'Beta' |
                Write-DbaXTableData -Provider SqlServer -ConnectionString 'Server=s;Database=db;Encrypt=True' -DestinationTable dbo.Import | Out-Null

            $script:lastBulkTable.Columns['Value'] | Should -Not -BeNullOrEmpty
            $script:lastBulkTable.Rows[0]['Value'] | Should -Be 'Alpha'
            $script:lastBulkTable.Rows[1]['Value'] | Should -Be 'Beta'
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastBulkTable = $null
        }
    }

    it 'preserves explicit null pipeline input as values' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastBulkTable = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $table)
            $script:lastBulkTable = $table
        })

        try {
            $null, 'Beta' |
                Write-DbaXTableData -Provider SqlServer -ConnectionString 'Server=s;Database=db;Encrypt=True' -DestinationTable dbo.Import | Out-Null

            $script:lastBulkTable.Columns['Value'] | Should -Not -BeNullOrEmpty
            $script:lastBulkTable.Rows.Count | Should -Be 2
            $script:lastBulkTable.Rows[0]['Value'] | Should -Be ([DBNull]::Value)
            $script:lastBulkTable.Rows[1]['Value'] | Should -Be 'Beta'
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastBulkTable = $null
        }
    }

    it 'honors WhatIf and skips provider execution' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetProperty('BulkInsertOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:bulkCalls = 0
        $prop.SetValue($null, [scriptblock]{
            $script:bulkCalls++
        })

        try {
            [pscustomobject]@{ Id = 1 } |
                Write-DbaXTableData -Provider SqlServer -ConnectionString 'Server=s;Database=db;Encrypt=True' -DestinationTable dbo.Import -WhatIf | Out-Null
            $script:bulkCalls | Should -Be 0
        } finally {
            $prop.SetValue($null, $orig)
            $script:bulkCalls = 0
        }
    }

    it 'rejects SQLite bulk copy timeout' {
        {
            [pscustomobject]@{ Id = 1 } |
                Write-DbaXTableData -Provider SQLite -ConnectionString 'Data Source=C:\Temp\bulk-test.db' -DestinationTable Import -BulkCopyTimeout 30 -ErrorAction Stop
        } | Should -Throw
    }

    it 'clears the destination once before the first written row' {
        $path = Join-Path ([System.IO.Path]::GetTempPath()) ("dbax-clear-{0}.db" -f [guid]::NewGuid().ToString('N'))
        $connectionString = "Data Source=$path"
        try {
            Invoke-DbaXSQLite -Database $path -Query 'CREATE TABLE Import (Id INTEGER NOT NULL, Name TEXT NULL); INSERT INTO Import VALUES (99, ''old'');' -ErrorAction Stop | Out-Null

            1..3 | ForEach-Object { [pscustomobject]@{ Id = $_; Name = "Row $_" } } |
                Write-DbaXTableData -Provider SQLite -ConnectionString $connectionString -DestinationTable Import -InputBatchSize 2 -ClearDestination -ErrorAction Stop
            [pscustomobject]@{ Id = 4; Name = 'Row 4' } |
                Write-DbaXTableData -Provider SQLite -ConnectionString $connectionString -DestinationTable Import -ErrorAction Stop

            $ids = @(Invoke-DbaXSQLite -Database $path -Query 'SELECT Id FROM Import ORDER BY Id' -ErrorAction Stop | ForEach-Object Id)
            $ids | Should -Be @(1, 2, 3, 4)
        } finally {
            try { [Microsoft.Data.Sqlite.SqliteConnection]::ClearAllPools() } catch { }
            Remove-Item -LiteralPath $path -ErrorAction SilentlyContinue
        }
    }

    it 'rejects an invalid ColumnMap before clearing the destination' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Instance
        $cmdlet = [DBAClientX.PowerShell.CmdletWriteDbaXTableData]::new()
        $cmdlet.Provider = 'SqlServer'
        $cmdlet.ConnectionString = 'Server=unreachable.invalid;Database=App;Connect Timeout=1'
        $cmdlet.DestinationTable = 'dbo.Import'
        $cmdlet.ClearDestination = $true
        $cmdlet.ColumnMap = @{ Name = ' ' }
        $clear = [DBAClientX.PowerShell.CmdletWriteDbaXTableData].GetMethod('ClearDestinationOnce', $binding)

        $failure = { $clear.Invoke($cmdlet, @()) } | Should -Throw -PassThru
        $failure.Exception.InnerException | Should -BeOfType [System.Management.Automation.PSArgumentException]
    }

    it 'rejects SQL Server bulk options for other providers' {
        {
            [pscustomobject]@{ Id = 1 } |
                Write-DbaXTableData -Provider PostgreSql -ConnectionString 'Host=localhost;Database=app' -DestinationTable Import -TableLock -ErrorAction Stop
        } | Should -Throw
    }
}
