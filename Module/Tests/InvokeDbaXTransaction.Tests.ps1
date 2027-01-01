$env:DBACLIENTX_USE_DEVELOPMENT_BINARIES = 'true'
Import-Module "$PSScriptRoot/../DbaClientX.psd1" -Force

function Global:New-TransactionTestClient {
    param(
        [Parameter(Mandatory)]
        [hashtable] $State
    )

    $client = [pscustomobject]@{
        CommandTimeout = 0
        IsInTransaction = $false
        State = $State
    }

    $client | Add-Member -MemberType ScriptMethod -Name BeginTransaction -Value {
        $this.State.BeginCalls++
        $this.State.BeginArguments = @($args)
        if ($this.State.ThrowOnBegin) {
            throw [System.InvalidOperationException]::new('begin failed')
        }

        $this.IsInTransaction = $true
    }

    $client | Add-Member -MemberType ScriptMethod -Name Commit -Value {
        $this.State.CommitCalls++
        if ($this.State.ThrowOnCommit) {
            throw [System.InvalidOperationException]::new('commit failed')
        }

        $this.IsInTransaction = $false
    }

    $client | Add-Member -MemberType ScriptMethod -Name Rollback -Value {
        $this.State.RollbackCalls++
        if ($this.State.ThrowOnRollback) {
            throw [System.InvalidOperationException]::new('rollback failed')
        }

        $this.IsInTransaction = $false
    }

    $client | Add-Member -MemberType ScriptMethod -Name Dispose -Value {
        $this.State.DisposeCalls++
    }

    return $client
}

Describe 'Invoke-DbaX*Transaction cmdlets' {
    BeforeEach {
        $global:DbaXTransactionClientFactoryOverrides = @{}
    }

    AfterEach {
        $global:DbaXTransactionClientFactoryOverrides = @{}
    }

    It 'exports transaction helper cmdlets' {
        Get-Command Invoke-DbaXTransaction | Should -Not -BeNullOrEmpty
        Get-Command Invoke-DbaXMySqlTransaction | Should -Not -BeNullOrEmpty
        Get-Command Invoke-DbaXPostgreSqlTransaction | Should -Not -BeNullOrEmpty
        Get-Command Invoke-DbaXOracleTransaction | Should -Not -BeNullOrEmpty
        Get-Command Invoke-DbaXSQLiteTransaction | Should -Not -BeNullOrEmpty
        Get-Command Invoke-DbaXTransaction | Select-Object -ExpandProperty CommandType | Should -Be 'Cmdlet'
    }

    It 'commits and disposes SQL Server transactions on success' {
        $state = @{
            BeginCalls = 0
            CommitCalls = 0
            RollbackCalls = 0
            DisposeCalls = 0
            BeginArguments = @()
        }
        $global:DbaXTransactionClientFactoryOverrides['SqlServer'] = {
            New-TransactionTestClient -State $state
        }

        $result = Invoke-DbaXTransaction -Server 'sql' -Database 'app' -QueryTimeout 15 -ArgumentList 'value' -ScriptBlock {
            param($client, $item)
            $client.CommandTimeout | Should -Be 15
            $item | Should -Be 'value'
            'done'
        }

        $result | Should -Be 'done'
        $state.BeginCalls | Should -Be 1
        $state.CommitCalls | Should -Be 1
        $state.RollbackCalls | Should -Be 0
        $state.DisposeCalls | Should -Be 1
        $state.BeginArguments[0] | Should -Be 'sql'
        $state.BeginArguments[1] | Should -Be 'app'
        $state.BeginArguments[2] | Should -BeTrue
        $state.BeginArguments[3] | Should -Be ([System.Data.IsolationLevel]::ReadCommitted)
    }

    It 'rolls back and disposes SQL Server transactions on failure' {
        $state = @{
            BeginCalls = 0
            CommitCalls = 0
            RollbackCalls = 0
            DisposeCalls = 0
            BeginArguments = @()
        }
        $global:DbaXTransactionClientFactoryOverrides['SqlServer'] = {
            New-TransactionTestClient -State $state
        }

        { Invoke-DbaXTransaction -Server 'sql' -Database 'app' -ScriptBlock { throw 'boom' } -ErrorAction Stop } | Should -Throw 'boom'
        $state.BeginCalls | Should -Be 1
        $state.CommitCalls | Should -Be 0
        $state.RollbackCalls | Should -Be 1
        $state.DisposeCalls | Should -Be 1
    }

    It 'preserves null output from transaction script blocks' {
        $state = @{
            BeginCalls = 0
            CommitCalls = 0
            RollbackCalls = 0
            DisposeCalls = 0
            BeginArguments = @()
        }
        $global:DbaXTransactionClientFactoryOverrides['SqlServer'] = {
            New-TransactionTestClient -State $state
        }

        $result = Invoke-DbaXTransaction -Server 'sql' -Database 'app' -ScriptBlock { $null }

        $result | Should -BeNullOrEmpty
        $state.CommitCalls | Should -Be 1
        $state.RollbackCalls | Should -Be 0
    }

    It 'preserves extended members from transaction script block output' {
        $state = @{
            BeginCalls = 0
            CommitCalls = 0
            RollbackCalls = 0
            DisposeCalls = 0
            BeginArguments = @()
        }
        $global:DbaXTransactionClientFactoryOverrides['SqlServer'] = {
            New-TransactionTestClient -State $state
        }

        $result = Invoke-DbaXTransaction -Server 'sql' -Database 'app' -ScriptBlock {
            'row' | Add-Member -MemberType NoteProperty -Name Extra -Value 'kept' -PassThru
        }

        $result | Should -Be 'row'
        $result.Extra | Should -Be 'kept'
        $state.CommitCalls | Should -Be 1
        $state.RollbackCalls | Should -Be 0
    }

    It 'rolls back when ErrorAction Stop turns script block errors terminating' {
        $state = @{
            BeginCalls = 0
            CommitCalls = 0
            RollbackCalls = 0
            DisposeCalls = 0
            BeginArguments = @()
        }
        $global:DbaXTransactionClientFactoryOverrides['SqlServer'] = {
            New-TransactionTestClient -State $state
        }

        {
            Invoke-DbaXTransaction -Server 'sql' -Database 'app' -ScriptBlock {
                Write-Error 'transaction body failed'
                'should-not-commit'
            } -ErrorAction Stop
        } | Should -Throw '*transaction body failed*'

        $state.CommitCalls | Should -Be 0
        $state.RollbackCalls | Should -Be 1
        $state.DisposeCalls | Should -Be 1
    }

    It 'undoes earlier statements when a later one fails with default error handling' {
        $path = Join-Path ([System.IO.Path]::GetTempPath()) ("dbax-transaction-{0}.db" -f [guid]::NewGuid().ToString('N'))
        try {
            Invoke-DbaXSQLite -Database $path -Query 'CREATE TABLE T (Id INTEGER PRIMARY KEY)' -ErrorAction Stop | Out-Null

            $written = [System.Collections.Generic.List[int]]::new()
            {
                Invoke-DbaXSQLiteTransaction -Database $path -ScriptBlock {
                    param($client)
                    $written.Add($client.ExecuteNonQuery($path, 'INSERT INTO T VALUES (1)', $null, $true))
                    $null = $client.ExecuteNonQuery($path, 'INSERT INTO T VALUES (1)', $null, $true)
                    $null = $client.ExecuteNonQuery($path, 'INSERT INTO T VALUES (2)', $null, $true)
                }
            } | Should -Throw '*UNIQUE constraint failed*'

            $written | Should -Be @(1)
            (Invoke-DbaXSQLite -Database $path -Query 'SELECT COUNT(*) AS Rows FROM T' -ErrorAction Stop).Rows | Should -Be 0
        } finally {
            try { [Microsoft.Data.Sqlite.SqliteConnection]::ClearAllPools() } catch { }
            Remove-Item -LiteralPath $path -ErrorAction SilentlyContinue
        }
    }

    It 'commits when a command in the block may fail by its own ErrorAction' {
        $state = @{
            BeginCalls = 0
            CommitCalls = 0
            RollbackCalls = 0
            DisposeCalls = 0
            BeginArguments = @()
        }
        $global:DbaXTransactionClientFactoryOverrides['SqlServer'] = {
            New-TransactionTestClient -State $state
        }

        $result = Invoke-DbaXTransaction -Server 'sql' -Database 'app' -ScriptBlock {
            Write-Error 'optional step failed' -ErrorAction SilentlyContinue
            'done'
        }

        $result | Should -Be 'done'
        $state.CommitCalls | Should -Be 1
        $state.RollbackCalls | Should -Be 0
    }

    It 'surfaces rollback failures as aggregate exceptions' {
        $state = @{
            BeginCalls = 0
            CommitCalls = 0
            RollbackCalls = 0
            DisposeCalls = 0
            BeginArguments = @()
            ThrowOnRollback = $true
        }
        $global:DbaXTransactionClientFactoryOverrides['SqlServer'] = {
            New-TransactionTestClient -State $state
        }

        $failure = $null
        try {
            Invoke-DbaXTransaction -Server 'sql' -Database 'app' -ScriptBlock { throw [System.InvalidOperationException]::new('boom') } -ErrorAction Stop
        } catch {
            $failure = $_.Exception
        }

        $failure | Should -BeOfType ([System.AggregateException])
        $failure.InnerExceptions.Count | Should -Be 2
        $state.RollbackCalls | Should -Be 1
        $state.DisposeCalls | Should -Be 1
    }

    It 'honors WhatIf and skips client creation' {
        $script:factoryCalls = 0
        $global:DbaXTransactionClientFactoryOverrides['SqlServer'] = {
            $script:factoryCalls++
            New-TransactionTestClient -State @{
                BeginCalls = 0
                CommitCalls = 0
                RollbackCalls = 0
                DisposeCalls = 0
                BeginArguments = @()
            }
        }

        Invoke-DbaXTransaction -Server 'sql' -Database 'app' -ScriptBlock { 'unused' } -WhatIf | Out-Null
        $script:factoryCalls | Should -Be 0
    }

    It 'passes PSCredential values to explicit-auth providers' {
        $state = @{
            BeginCalls = 0
            CommitCalls = 0
            RollbackCalls = 0
            DisposeCalls = 0
            BeginArguments = @()
        }
        $secure = ConvertTo-SecureString 'p' -AsPlainText -Force
        $credential = [pscredential]::new('u', $secure)
        $global:DbaXTransactionClientFactoryOverrides['MySql'] = {
            New-TransactionTestClient -State $state
        }

        Invoke-DbaXMySqlTransaction -Server 'mysql' -Database 'app' -Credential $credential -ScriptBlock { 'ok' } | Out-Null

        $state.BeginArguments[0] | Should -Be 'mysql'
        $state.BeginArguments[1] | Should -Be 'app'
        $state.BeginArguments[2] | Should -Be 'u'
        $state.BeginArguments[3] | Should -Be 'p'
        $state.CommitCalls | Should -Be 1
        $state.DisposeCalls | Should -Be 1
    }

    It 'uses explicit credentials for PostgreSQL transactions' {
        $state = @{
            BeginCalls = 0
            CommitCalls = 0
            RollbackCalls = 0
            DisposeCalls = 0
            BeginArguments = @()
        }
        $global:DbaXTransactionClientFactoryOverrides['PostgreSql'] = {
            New-TransactionTestClient -State $state
        }

        Invoke-DbaXPostgreSqlTransaction -Server 'pg' -Database 'app' -Username 'user' -Password 'pass' -ScriptBlock { 'ok' } | Out-Null

        $state.BeginArguments[2] | Should -Be 'user'
        $state.BeginArguments[3] | Should -Be 'pass'
        $state.CommitCalls | Should -Be 1
    }

    It 'uses explicit credentials for Oracle transactions' {
        $state = @{
            BeginCalls = 0
            CommitCalls = 0
            RollbackCalls = 0
            DisposeCalls = 0
            BeginArguments = @()
        }
        $global:DbaXTransactionClientFactoryOverrides['Oracle'] = {
            New-TransactionTestClient -State $state
        }

        Invoke-DbaXOracleTransaction -Server 'ora' -Database 'svc' -Username 'user' -Password 'pass' -ScriptBlock { 'ok' } | Out-Null

        $state.BeginArguments[0] | Should -Be 'ora'
        $state.BeginArguments[1] | Should -Be 'svc'
        $state.BeginArguments[2] | Should -Be 'user'
        $state.BeginArguments[3] | Should -Be 'pass'
        $state.CommitCalls | Should -Be 1
    }

    It 'commits and disposes SQLite transactions on success' {
        $state = @{
            BeginCalls = 0
            CommitCalls = 0
            RollbackCalls = 0
            DisposeCalls = 0
            BeginArguments = @()
        }
        $global:DbaXTransactionClientFactoryOverrides['SQLite'] = {
            New-TransactionTestClient -State $state
        }

        Invoke-DbaXSQLiteTransaction -Database 'app.db' -QueryTimeout 9 -ScriptBlock {
            param($client)
            $client.CommandTimeout | Should -Be 9
            'ok'
        } | Out-Null

        $state.BeginArguments[0] | Should -Be 'app.db'
        $state.BeginArguments[1] | Should -Be ([System.Data.IsolationLevel]::ReadCommitted)
        $state.CommitCalls | Should -Be 1
        $state.DisposeCalls | Should -Be 1
    }

    It 'binds PowerShell command output through the SQLite transaction client' {
        $database = Join-Path $TestDrive 'transaction-parameters.db'
        $date = [datetime]::new(2026, 12, 7)
        $null = Invoke-DbaXSQLiteNonQuery -Database $database -Query 'CREATE TABLE TestData (Stamp TEXT, Label TEXT)'
        $parameters = [System.Collections.Generic.Dictionary[string, object]]::new()
        $parameters['@stamp'] = Get-Date -Date $date -Format 'yyyyMMdd'
        $typed = [DBAClientX.DbaParameterValue]::new('abcdef', [System.Data.DbType]::String, 3)
        $parameters['@label'] = Write-Output $typed

        Invoke-DbaXSQLiteTransaction -Database $database -ArgumentList $database, $parameters -ErrorAction Stop -ScriptBlock {
            param($client, $path, $values)
            $client.ExecuteNonQuery($path, 'INSERT INTO TestData VALUES (@stamp, @label)', $values, $true, $null, $null)
        } | Should -Be 1

        $row = Invoke-DbaXSQLite -Database $database -Query 'SELECT Stamp, Label FROM TestData'
        $row.Stamp | Should -BeExactly $date.ToString('yyyyMMdd')
        $row.Label | Should -BeExactly 'abc'
    }

    It 'warns for unsafe sqlite transaction paths' {
        $warnings = $null

        Invoke-DbaXSQLiteTransaction -Database '../unsafe.db' -ScriptBlock { 'unused' } -ErrorAction Continue -WarningVariable warnings | Out-Null

        @($warnings).Count | Should -BeGreaterThan 0
        ($warnings -join "`n") | Should -Match 'unsafe relative path'
    }

    It 'skips sqlite validation warnings under WhatIf' {
        $warnings = $null

        Invoke-DbaXSQLiteTransaction -Database '../unsafe.db' -ScriptBlock { 'unused' } -WhatIf -WarningVariable warnings | Out-Null

        @($warnings).Count | Should -Be 0
    }

    It 'throws on unsafe sqlite transaction paths when ErrorAction is Stop' {
        { Invoke-DbaXSQLiteTransaction -Database '../unsafe.db' -ScriptBlock { 'unused' } -ErrorAction Stop } | Should -Throw
    }
}
