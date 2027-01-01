using System.Data;
using System.Management.Automation;
using System.Management.Automation.Runspaces;
using DBAClientX;
using DBAClientX.PowerShell;
using Microsoft.Data.SqlClient;

namespace DbaClientX.Tests;

[Collection(CmdletFactoryCollection.Name)]
public class SqlServerConnectionCmdletTests
{
    [Fact]
    public void NewConnection_CarriesSignInAndOptionsToInvokeQuery()
    {
        var capture = RunQuery(
            "New-DbaXConnection -Server sql01 -Database app -Username reader -Password secret -ApplicationIntent ReadOnly -MultiSubnetFailover | " +
            "Invoke-DbaXQuery -Query 'SELECT 1' -ReturnType DataTable");

        var builder = new SqlConnectionStringBuilder(capture.ConnectionString);
        Assert.Equal("sql01", builder.DataSource);
        Assert.Equal("app", builder.InitialCatalog);
        Assert.Equal("reader", builder.UserID);
        Assert.False(builder.IntegratedSecurity);
        Assert.Equal(ApplicationIntent.ReadOnly, builder.ApplicationIntent);
        Assert.True(builder.MultiSubnetFailover);
    }

    [Fact]
    public void CmdletParameters_WinOverTheConnection()
    {
        var capture = RunQuery(
            "$c = New-DbaXConnection -Server sql01 -Database app -Username reader -Password secret; " +
            "$cred = [pscredential]::new('writer', (ConvertTo-SecureString 'pw' -AsPlainText -Force)); " +
            "Invoke-DbaXQuery -SqlInstance $c -Database other -SqlCredential $cred -Port 1500 -Query 'SELECT 1' -ReturnType DataTable");

        var builder = new SqlConnectionStringBuilder(capture.ConnectionString);
        Assert.Equal("sql01,1500", builder.DataSource);
        Assert.Equal("other", builder.InitialCatalog);
        Assert.Equal("writer", builder.UserID);
    }

    [Fact]
    public void AccessToken_SignsInWithTheTokenOnly()
    {
        var capture = RunQuery(
            "Invoke-DbaXQuery -Server sql01 -Database app -Username ignored -Password ignored -AccessToken ([pscustomobject]@{ Token = 'abc'; ExpiresOn = [DateTimeOffset]::UtcNow.AddHours(1) }) " +
            "-Query 'SELECT 1' -ReturnType DataTable");

        var builder = new SqlConnectionStringBuilder(capture.ConnectionString);
        Assert.False(builder.IntegratedSecurity);
        Assert.True(string.IsNullOrEmpty(builder.UserID));
        Assert.NotNull(capture.TokenCallback);
    }

    [Fact]
    public void ConnectionOutput_HidesThePassword()
    {
        using var powerShell = PowerShell.Create(CreateState());
        powerShell.AddScript("New-DbaXConnection -Server sql01 -Username reader -Password secret | Out-String");

        var text = string.Concat(powerShell.Invoke().Select(item => item.ToString()));

        Assert.False(powerShell.HadErrors);
        Assert.Contains("SqlLogin", text, StringComparison.Ordinal);
        Assert.DoesNotContain("secret", text, StringComparison.Ordinal);
    }

    [Fact]
    public void PasswordOverride_KeepsTheConnectionsLogin()
    {
        var capture = RunQuery(
            "$c = New-DbaXConnection -Server sql01 -Username reader -Password old; " +
            "Invoke-DbaXQuery -Server $c -Password new -Query 'SELECT 1' -ReturnType DataTable");

        var builder = new SqlConnectionStringBuilder(capture.ConnectionString);
        Assert.Equal("reader", builder.UserID);
        Assert.Equal("new", builder.Password);
        Assert.False(builder.IntegratedSecurity);
    }

    [Fact]
    public void UsernameOverride_KeepsTheConnectionsPassword()
    {
        var capture = RunQuery(
            "$c = New-DbaXConnection -Server sql01 -Username reader -Password secret; " +
            "Invoke-DbaXQuery -Server $c -Username writer -Query 'SELECT 1' -ReturnType DataTable");

        var builder = new SqlConnectionStringBuilder(capture.ConnectionString);
        Assert.Equal("writer", builder.UserID);
        Assert.Equal("secret", builder.Password);
    }

    [Fact]
    public void ConnectionStringOutput_HidesThePassword()
    {
        using var powerShell = PowerShell.Create(CreateState());
        powerShell.AddScript("New-DbaXConnection -Server 'Server=sql01;User ID=reader;Password=secret' | Format-List * | Out-String");

        var text = string.Concat(powerShell.Invoke().Select(item => item.ToString()));

        Assert.False(powerShell.HadErrors);
        Assert.Contains("sql01", text, StringComparison.Ordinal);
        Assert.DoesNotContain("secret", text, StringComparison.Ordinal);
    }

    [Fact]
    public void NewConnection_ReportsABlankServerAndContinues()
    {
        using var powerShell = PowerShell.Create(CreateState());
        powerShell.AddScript("New-DbaXConnection -Server ' ', sql02 -ErrorAction SilentlyContinue -ErrorVariable failed; $global:failedCount = $failed.Count");

        var results = powerShell.Invoke();

        Assert.Single(results);
        Assert.Equal("sql02", results[0].ToString());
        Assert.Equal(1, powerShell.Runspace.SessionStateProxy.GetVariable("failedCount"));
    }

    [Fact]
    public void TestConnection_ReturnsFalseWhenOverridesCannotFormAConnectionString()
    {
        using var powerShell = PowerShell.Create(CreateState());
        powerShell.AddScript(
            "Test-DbaXConnection -Provider SqlServer -ConnectionString 'Database=App' -TrustServerCertificate -SkipPing; " +
            "Test-DbaXConnection -Provider SqlServer -ConnectionString 'Database=App' -TrustServerCertificate -SkipPing -Detailed");

        var results = powerShell.Invoke();

        Assert.False(powerShell.HadErrors, string.Join(Environment.NewLine, powerShell.Streams.Error.Select(e => e.ToString())));
        Assert.Equal(2, results.Count);
        Assert.Equal(false, results[0].BaseObject);
        Assert.Equal(false, results[1].Properties["Succeeded"].Value);
        Assert.Equal(false, results[1].Properties["PingAttempted"].Value);
        Assert.Contains("server", (string)results[1].Properties["ValidationMessage"].Value, StringComparison.OrdinalIgnoreCase);
    }

    private static Capture RunQuery(string script)
    {
        var capture = new Capture();
        CmdletIInvokeDbaXQuery.SqlServerFactory = () => new CapturingSqlServer(capture);
        try
        {
            using var powerShell = PowerShell.Create(CreateState());
            powerShell.AddScript(script);
            powerShell.Invoke();
            Assert.False(powerShell.HadErrors, string.Join(Environment.NewLine, powerShell.Streams.Error.Select(e => e.ToString())));
            return capture;
        }
        finally
        {
            CmdletIInvokeDbaXQuery.SqlServerFactory = () => new SqlServer();
        }
    }

    private static InitialSessionState CreateState()
    {
        var state = InitialSessionState.CreateDefault();
        state.Commands.Add(new SessionStateCmdletEntry("Invoke-DbaXQuery", typeof(CmdletIInvokeDbaXQuery), null));
        state.Commands.Add(new SessionStateCmdletEntry("New-DbaXConnection", typeof(CmdletNewDbaXConnection), null));
        state.Commands.Add(new SessionStateCmdletEntry("Test-DbaXConnection", typeof(CmdletTestDbaXConnection), null));
        return state;
    }

    private sealed class Capture
    {
        internal string ConnectionString { get; set; } = string.Empty;
        internal object? TokenCallback { get; set; }
    }

    private sealed class CapturingSqlServer(Capture capture) : SqlServer
    {
        public override Task<object?> QueryAsync(
            string connectionString,
            string query,
            IDictionary<string, object?>? parameters = null,
            bool useTransaction = false,
            CancellationToken cancellationToken = default,
            IDictionary<string, SqlDbType>? parameterTypes = null,
            IDictionary<string, ParameterDirection>? parameterDirections = null)
        {
            capture.ConnectionString = connectionString;
            capture.TokenCallback = ConnectionOptions.AccessTokenCallback;
            return Task.FromResult<object?>(new DataTable());
        }
    }
}
