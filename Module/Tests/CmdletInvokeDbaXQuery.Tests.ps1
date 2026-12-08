Import-Module "$PSScriptRoot/../DbaClientX.psd1" -Force

describe 'Invoke-DbaXQuery cmdlet' {
    it 'is exported' {
        Get-Command Invoke-DbaXQuery | Should -Not -BeNullOrEmpty
    }

    it 'supports StoredProcedure parameter' {
        (Get-Command Invoke-DbaXQuery).Parameters.Keys | Should -Contain 'StoredProcedure'
    }

    it 'supports Stream parameter' {
        (Get-Command Invoke-DbaXQuery).Parameters.Keys | Should -Contain 'Stream'
    }

    it 'keeps every result table for a streamed <Name> DataSet' -Skip:(-not $env:DBACLIENTX_SQLSERVER_TEST_CONNECTION) -ForEach @(
        @{ Name = 'query' }
        @{ Name = 'stored procedure' }
    ) {
        $sql = 'SELECT TOP (0) 10 AS FirstValue; SELECT 20 AS SecondValue;'
        $options = @{
            Server = $env:DBACLIENTX_SQLSERVER_TEST_CONNECTION
            Stream = $true
            As = 'DataSet'
            ErrorAction = 'Stop'
        }
        if ($Name -eq 'query') {
            $options.Query = $sql
        } else {
            $options.StoredProcedure = 'sys.sp_executesql'
            $options.Parameters = @{ stmt = $sql }
        }

        $result = Invoke-DbaXQuery @options
        $result.Tables.Count | Should -Be 2
        $result.Tables[0].Columns[0].ColumnName | Should -BeExactly 'FirstValue'
        $result.Tables[0].Rows.Count | Should -Be 0
        $result.Tables[1].Rows[0].SecondValue | Should -Be 20
    }

    it 'supports the owned DataReader parameter set' {
        $command = Get-Command Invoke-DbaXQuery
        $command.Parameters.Keys | Should -Contain 'AsDataReader'
        @($command.ParameterSets.Name) | Should -Contain 'QueryReader'
    }

    it 'keeps DataReader output exclusive from row streaming and buffered return types' {
        { Invoke-DbaXQuery -Server s -Database db -Query 'SELECT 1' -AsDataReader -Stream -ErrorAction Stop } | Should -Throw
        { Invoke-DbaXQuery -Server s -Database db -Query 'SELECT 1' -AsDataReader -ReturnType DataTable -ErrorAction Stop } | Should -Throw
    }

    it 'supports Username and Password parameters' {
        (Get-Command Invoke-DbaXQuery).Parameters.Keys | Should -Contain 'Username'
        (Get-Command Invoke-DbaXQuery).Parameters.Keys | Should -Contain 'Password'
    }

    it 'supports Credential parameter' {
        (Get-Command Invoke-DbaXQuery).Parameters.Keys | Should -Contain 'Credential'
    }

    it 'supports TrustServerCertificate parameter' {
        (Get-Command Invoke-DbaXQuery).Parameters.Keys | Should -Contain 'TrustServerCertificate'
    }

    it 'fails when Server is empty' {
        { Invoke-DbaXQuery -Server '' -Database db -Query 'SELECT 1' -ErrorAction Stop } | Should -Throw
    }

    it 'fails when Database is empty' {
        { Invoke-DbaXQuery -Server s -Database '' -Query 'SELECT 1' -ErrorAction Stop } | Should -Throw
    }

    it 'fails when Query is empty' {
        { Invoke-DbaXQuery -Server s -Database db -Query '' -ErrorAction Stop } | Should -Throw
    }

    it 'fails when StoredProcedure is empty' {
        { Invoke-DbaXQuery -Server s -Database db -StoredProcedure '' -ErrorAction Stop } | Should -Throw
    }

    it 'passes credentials to query execution when supplied' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletIInvokeDbaXQuery].GetProperty('QueryOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastQueryCall = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $parameters, $dbParameters)
            $script:lastQueryCall = [pscustomobject]@{
                Integrated = [string]::IsNullOrEmpty($cmdlet.Username) -and [string]::IsNullOrEmpty($cmdlet.Password)
                User = $cmdlet.Username
                Pass = $cmdlet.Password
            }
            return $null
        })
        try {
            Invoke-DbaXQuery -Server s -Database db -Query 'SELECT 1' -Username u -Password p | Out-Null
            $script:lastQueryCall.Integrated | Should -BeFalse
            $script:lastQueryCall.User | Should -Be 'u'
            $script:lastQueryCall.Pass | Should -Be 'p'
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastQueryCall = $null
        }
    }

    it 'accepts PSCredential for query execution' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletIInvokeDbaXQuery].GetProperty('QueryOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastQueryCredentialCall = $null
        $secure = ConvertTo-SecureString 'p' -AsPlainText -Force
        $credential = [pscredential]::new('u', $secure)
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $parameters, $dbParameters)
            $script:lastQueryCredentialCall = [pscustomobject]@{
                CredentialUser = $cmdlet.Credential.UserName
                Username = $cmdlet.Username
                Password = $cmdlet.Password
            }
            return $null
        })
        try {
            Invoke-DbaXQuery -Server s -Database db -Query 'SELECT 1' -Credential $credential | Out-Null
            $script:lastQueryCredentialCall.CredentialUser | Should -Be 'u'
            $script:lastQueryCredentialCall.Username | Should -Be ''
            $script:lastQueryCredentialCall.Password | Should -Be ''
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastQueryCredentialCall = $null
        }
    }

    it 'passes QueryTimeout and Parameters to query execution' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletIInvokeDbaXQuery].GetProperty('QueryOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastQueryOptions = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $parameters, $dbParameters)
            $script:lastQueryOptions = [pscustomobject]@{
                Timeout = $cmdlet.QueryTimeout
                ParameterValue = $parameters['A']
            }
            return $null
        })
        try {
            Invoke-DbaXQuery -Server s -Database db -Query 'SELECT 1' -QueryTimeout 11 -Parameters @{ A = 1 } | Out-Null
            $script:lastQueryOptions.Timeout | Should -Be 11
            $script:lastQueryOptions.ParameterValue | Should -Be 1
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastQueryOptions = $null
        }
    }

    it 'passes TrustServerCertificate to query execution' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletIInvokeDbaXQuery].GetProperty('QueryOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastQueryTrustServerCertificate = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $parameters, $dbParameters)
            $script:lastQueryTrustServerCertificate = $cmdlet.TrustServerCertificate.IsPresent
            return $null
        })
        try {
            Invoke-DbaXQuery -Server s -Database db -Query 'SELECT 1' -TrustServerCertificate | Out-Null
            $script:lastQueryTrustServerCertificate | Should -BeTrue
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastQueryTrustServerCertificate = $null
        }
    }

    it 'preserves results from typed task query overrides' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletIInvokeDbaXQuery].GetProperty('QueryOverride', $binding)
        $orig = $prop.GetValue($null)
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $parameters, $dbParameters)
            $table = [System.Data.DataTable]::new()
            $null = $table.Columns.Add('Value', [int])
            $row = $table.NewRow()
            $row['Value'] = 1
            $table.Rows.Add($row)
            return [System.Threading.Tasks.Task[System.Data.DataTable]]::FromResult($table)
        })
        try {
            $rows = @(Invoke-DbaXQuery -Server s -Database db -Query 'SELECT 1')
            $rows.Count | Should -Be 1
            $rows[0].Value | Should -Be 1
        } finally {
            $prop.SetValue($null, $orig)
        }
    }

    it 'emits PSObject columns instead of exposing the internal column count' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletIInvokeDbaXQuery].GetProperty('QueryOverride', $binding)
        $orig = $prop.GetValue($null)
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $parameters, $dbParameters)
            $table = [System.Data.DataTable]::new()
            $null = $table.Columns.Add('Id', [int])
            $null = $table.Columns.Add('DisplayName', [string])
            $null = $table.Rows.Add(1, 'Row 1')
            return [System.Threading.Tasks.Task[System.Data.DataTable]]::FromResult($table)
        })
        try {
            $rows = @(Invoke-DbaXQuery -Server s -Database db -Query 'SELECT 1' -ReturnType PSObject)
            $rows.Count | Should -Be 1
            $rows[0].PSObject.Properties.Name | Should -Contain 'Id'
            $rows[0].PSObject.Properties.Name | Should -Contain 'DisplayName'
            $rows[0].Id | Should -Be 1
            $rows[0].DisplayName | Should -Be 'Row 1'
        } finally {
            $prop.SetValue($null, $orig)
        }
    }

    it 'canonicalizes reserved PowerShell column names without dropping the row' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletIInvokeDbaXQuery].GetProperty('QueryOverride', $binding)
        $orig = $prop.GetValue($null)
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $parameters, $dbParameters)
            $table = [System.Data.DataTable]::new()
            $null = $table.Columns.Add('Column_PSObject', [int])
            $null = $table.Columns.Add('PSObject', [int])
            $null = $table.Rows.Add(1, 2)
            return [System.Threading.Tasks.Task[System.Data.DataTable]]::FromResult($table)
        })
        try {
            $rows = @(Invoke-DbaXQuery -Server s -Database db -Query 'SELECT 1')
            $rows.Count | Should -Be 1
            $rows[0].Column_PSObject | Should -Be 1
            $rows[0].Column_PSObject1 | Should -Be 2
        } finally {
            $prop.SetValue($null, $orig)
        }
    }

    it 'streams rows asynchronously' {
        if ($PSVersionTable.PSEdition -ne 'Core') {
            Set-ItResult -Skipped -Because 'Streaming cmdlet execution is only available on Core targets.'
            return
        }
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletIInvokeDbaXQuery].GetProperty('QueryStreamOverride', $binding)
        $orig = $prop.GetValue($null)
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $parameters, $dbParameters)
            $table = [System.Data.DataTable]::new()
            $null = $table.Columns.Add('id', [int])
            foreach ($value in 1, 2) {
                $row = $table.NewRow()
                $row['id'] = $value
                $table.Rows.Add($row)
            }
            return $table.Rows
        })
        try {
            $rows = @(Invoke-DbaXQuery -Server s -Database db -Query 'SELECT 1' -Stream)
            $rows.Count | Should -Be 2
            $rows[0].id | Should -Be 1
            $rows[1].id | Should -Be 2
        } finally {
            $prop.SetValue($null, $orig)
        }
    }

    it 'passes stored procedure values and explicit metadata as DbParameter instances' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletIInvokeDbaXQuery].GetProperty('StoredProcedureOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastProcedureCall = $null
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $parameters, $dbParameters)
            $dbParameter = @($dbParameters)[0]
            $script:lastProcedureCall = [pscustomobject]@{
                Name = $dbParameter.ParameterName
                Value = $dbParameter.Value
                Type = $dbParameter.DbType
                Size = $dbParameter.Size
                User = $cmdlet.Username
            }
            return $null
        })
        try {
            $typed = [DBAClientX.DbaParameterValue]::new('Ada', [System.Data.DbType]::AnsiString, 12)
            Invoke-DbaXQuery -Server s -Database db -StoredProcedure sp -Username u -Password p -Parameters @{ A = (Write-Output $typed) } | Out-Null
            $script:lastProcedureCall.Name | Should -Be 'A'
            $script:lastProcedureCall.Value | Should -BeExactly 'Ada'
            $script:lastProcedureCall.Type | Should -Be ([System.Data.DbType]::AnsiString)
            $script:lastProcedureCall.Size | Should -Be 12
            $script:lastProcedureCall.User | Should -Be 'u'
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastProcedureCall = $null
        }
    }

    it 'accepts PSCredential for stored procedure execution' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletIInvokeDbaXQuery].GetProperty('StoredProcedureOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastProcedureCredentialCall = $null
        $secure = ConvertTo-SecureString 'p' -AsPlainText -Force
        $credential = [pscredential]::new('u', $secure)
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $parameters, $dbParameters)
            $script:lastProcedureCredentialCall = [pscustomobject]@{
                CredentialUser = $cmdlet.Credential.UserName
            }
            return $null
        })
        try {
            Invoke-DbaXQuery -Server s -Database db -StoredProcedure sp -Credential $credential | Out-Null
            $script:lastProcedureCredentialCall.CredentialUser | Should -Be 'u'
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastProcedureCredentialCall = $null
        }
    }

    it 'streams stored procedure rows asynchronously' {
        if ($PSVersionTable.PSEdition -ne 'Core') {
            Set-ItResult -Skipped -Because 'Streaming cmdlet execution is only available on Core targets.'
            return
        }
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletIInvokeDbaXQuery].GetProperty('StoredProcedureStreamOverride', $binding)
        $orig = $prop.GetValue($null)
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $parameters, $dbParameters)
            $table = [System.Data.DataTable]::new()
            $null = $table.Columns.Add('id', [int])
            foreach ($value in 1, 2) {
                $row = $table.NewRow()
                $row['id'] = $value
                $table.Rows.Add($row)
            }
            return $table.Rows
        })
        try {
            $rows = @(Invoke-DbaXQuery -Server s -Database db -StoredProcedure sp -Stream)
            $rows.Count | Should -Be 2
            $rows[0].id | Should -Be 1
            $rows[1].id | Should -Be 2
        } finally {
            $prop.SetValue($null, $orig)
        }
    }

    it 'honors WhatIf and skips query execution' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletIInvokeDbaXQuery].GetProperty('QueryOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:queryCalls = 0
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $parameters, $dbParameters)
            $script:queryCalls++
            return $null
        })
        try {
            Invoke-DbaXQuery -Server s -Database db -Query 'SELECT 1' -WhatIf | Out-Null
            $script:queryCalls | Should -Be 0
        } finally {
            $prop.SetValue($null, $orig)
            $script:queryCalls = 0
        }
    }

    it 'runs every GO batch against every piped server and labels rows' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletIInvokeDbaXQuery].GetProperty('QueryOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:batchCalls = 0
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $parameters, $dbParameters)
            $script:batchCalls++
            $table = [System.Data.DataTable]::new()
            $null = $table.Columns.Add('id', [int])
            $null = $table.Rows.Add($script:batchCalls)
            return [System.Threading.Tasks.Task[System.Data.DataTable]]::FromResult($table)
        })
        try {
            $rows = @('sql01', [pscustomobject]@{ SqlInstance = 'sql02' } |
                Invoke-DbaXQuery -Database db -Query "SELECT 1`nGO`n-- only a comment`nGO`nSELECT 2`ngo 2" -AppendServerInstance)

            $script:batchCalls | Should -Be 6
            $rows.Count | Should -Be 6
            @($rows.SqlInstance) | Should -Be @('sql01', 'sql01', 'sql01', 'sql02', 'sql02', 'sql02')
            $rows[5].id | Should -Be 6
        } finally {
            $prop.SetValue($null, $orig)
        }
    }

    it 'reads batches from InputFile' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletIInvokeDbaXQuery].GetProperty('QueryOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:fileCalls = 0
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $parameters, $dbParameters)
            $script:fileCalls++
            return [System.Threading.Tasks.Task[System.Data.DataTable]]::FromResult([System.Data.DataTable]::new())
        })
        try {
            $path = Join-Path $TestDrive 'script.sql'
            Set-Content -LiteralPath $path -Value "SELECT 1`r`nGO`r`nSELECT 'GO'`r`n"
            Invoke-DbaXQuery -Server s -Database db -InputFile $path | Out-Null

            $script:fileCalls | Should -Be 2
        } finally {
            $prop.SetValue($null, $orig)
        }
    }

    it 'rejects a data reader for several batches and labels on aggregate results' {
        { Invoke-DbaXQuery -Server s -Database db -Query "SELECT 1`nGO`nSELECT 2" -AsDataReader -ErrorAction Stop } | Should -Throw '*one server*'
        { Invoke-DbaXQuery -Server s -Database db -Query 'SELECT 1' -ReturnType DataTable -AppendServerInstance -ErrorAction Stop } | Should -Throw '*AppendServerInstance*'
    }
}
