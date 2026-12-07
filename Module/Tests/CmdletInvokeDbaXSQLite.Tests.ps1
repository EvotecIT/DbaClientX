Import-Module "$PSScriptRoot/../DbaClientX.psd1" -Force

describe 'Invoke-DbaXSQLite cmdlet' {
    it 'is exported' {
        Get-Command Invoke-DbaXSQLite | Should -Not -BeNullOrEmpty
    }

    it 'warns for unsafe sqlite paths' {
        $warnings = $null
        Invoke-DbaXSQLite -Database '../unsafe.db' -Query 'SELECT 1' -ErrorAction Continue -WarningVariable warnings | Out-Null

        @($warnings).Count | Should -BeGreaterThan 0
        ($warnings -join "`n") | Should -Match 'unsafe relative path'
    }

    it 'honors WhatIf and skips sqlite validation warnings' {
        $warnings = $null
        Invoke-DbaXSQLite -Database '../unsafe.db' -Query 'SELECT 1' -WhatIf -WarningVariable warnings | Out-Null

        @($warnings).Count | Should -Be 0
    }

    it 'throws on unsafe sqlite paths when ErrorAction is Stop' {
        { Invoke-DbaXSQLite -Database '../unsafe.db' -Query 'SELECT 1' -ErrorAction Stop } | Should -Throw
    }

    it 'streams rows on every PowerShell edition and stops early' {
        $path = Join-Path $TestDrive 'stream.db'
        Invoke-DbaXSQLite -Database $path -Query 'CREATE TABLE t(id INTEGER, mixed)' | Out-Null
        Invoke-DbaXSQLite -Database $path -Query "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 2000) INSERT INTO t SELECT x, CASE WHEN x % 2 = 0 THEN x ELSE 'text' END FROM c" | Out-Null

        $first = @(Invoke-DbaXSQLite -Database $path -Query 'SELECT id, mixed FROM t ORDER BY id' -Stream | Select-Object -First 2)
        $first.Count | Should -Be 2
        $first[0].mixed | Should -Be 'text'
        $first[1].mixed | Should -Be 2

        $rows = @(Invoke-DbaXSQLite -Database $path -Query 'SELECT id, mixed FROM t ORDER BY id' -Stream -ReturnType DataRow)
        $rows.Count | Should -Be 2000
        $rows[0] | Should -BeOfType System.Data.DataRow
        $rows[0].mixed | Should -Be 'text'
    }

    it 'runs non-query and scalar commands' {
        $path = Join-Path $TestDrive 'scalar.db'
        Invoke-DbaXSQLiteNonQuery -Database $path -Query 'CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)' | Should -Be 0
        Invoke-DbaXSQLiteNonQuery -Database $path -Query 'INSERT INTO users (name) VALUES (@name)' -Parameters @{ name = 'Ada' } | Should -Be 1

        (Invoke-DbaXSQLiteScalar -Database $path -Query 'SELECT COUNT(*) FROM users' -ReturnType PSObject).Value | Should -Be 1
        (Invoke-DbaXSQLiteScalar -Database $path -Query 'SELECT name FROM users').Value | Should -Be 'Ada'
    }

    it 'binds command output as SQLite parameters and preserves explicit size and nulls' {
        $date = [datetime]::new(2026, 12, 7)
        $typed = [DBAClientX.DbaParameterValue]::new('abcdef', [System.Data.DbType]::String, 3)
        $parameters = @{
            stamp = (Get-Date -Date $date -Format 'yyyyMMdd')
            typed = (Write-Output $typed)
            missing = $null
        }

        $query = 'SELECT @stamp AS Stamp, @typed AS Typed, @missing IS NULL AS MissingIsNull'
        $row = Invoke-DbaXSQLite -Database ':memory:' -Parameters $parameters -Query $query -ErrorAction Stop

        $row.Stamp | Should -BeExactly $date.ToString('yyyyMMdd')
        $row.Typed | Should -BeExactly 'abc'
        $row.MissingIsNull | Should -Be 1
    }

    it 'warns before running non-query and scalar commands on unsafe paths' {
        { Invoke-DbaXSQLiteNonQuery -Database '../unsafe.db' -Query 'SELECT 1' -ErrorAction Stop } | Should -Throw
        { Invoke-DbaXSQLiteScalar -Database '../unsafe.db' -Query 'SELECT 1' -ErrorAction Stop } | Should -Throw
    }
}
