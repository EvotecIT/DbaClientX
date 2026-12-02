Import-Module "$PSScriptRoot/../DbaClientX.psd1" -Force

describe 'Invoke-DbaXPostgreSqlScalar cmdlet' {
    it 'is exported' {
        Get-Command Invoke-DbaXPostgreSqlScalar | Should -Not -BeNullOrEmpty
    }

    it 'binds a dbatools-style SqlCredential and shapes the value' {
        $binding = [System.Reflection.BindingFlags]::NonPublic -bor [System.Reflection.BindingFlags]::Static
        $prop = [DBAClientX.PowerShell.CmdletInvokeDbaXPostgreSqlScalar].GetProperty('ScalarOverride', $binding)
        $orig = $prop.GetValue($null)
        $script:lastPostgreSqlScalar = $null
        $credential = [pscredential]::new('u', (ConvertTo-SecureString 'p' -AsPlainText -Force))
        $prop.SetValue($null, [scriptblock]{
            param($cmdlet, $parameters, $resolvedUsername, $resolvedPassword)
            $script:lastPostgreSqlScalar = [pscustomobject]@{ User = $resolvedUsername; Pass = $resolvedPassword }
            return 42
        })
        try {
            $result = Invoke-DbaXPostgreSqlScalar -Server s -Database db -Query 'SELECT 42' -SqlCredential $credential -ReturnType PSObject

            $result.Value | Should -Be 42
            $script:lastPostgreSqlScalar.User | Should -Be 'u'
            $script:lastPostgreSqlScalar.Pass | Should -Be 'p'
        } finally {
            $prop.SetValue($null, $orig)
            $script:lastPostgreSqlScalar = $null
        }
    }
}

describe 'SqlCredential alias' {
    it 'is available wherever a cmdlet takes a Credential' {
        $commands = Get-Command -Module DbaClientX | Where-Object { $_.Parameters.ContainsKey('Credential') }
        $commands | Should -Not -BeNullOrEmpty
        foreach ($command in $commands) {
            $command.Parameters['Credential'].Aliases | Should -Contain 'SqlCredential' -Because $command.Name
        }
    }
}
