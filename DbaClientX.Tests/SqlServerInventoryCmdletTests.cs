using System.Management.Automation;
using System.Management.Automation.Runspaces;
using DBAClientX;
using DBAClientX.PowerShell;
using DBAClientX.SqlServerManagement;
using Microsoft.Data.SqlClient;

namespace DbaClientX.Tests;

[Collection(CmdletFactoryCollection.Name)]
public class SqlServerInventoryCmdletTests
{
    [Fact]
    public void Wildcards_FilterEveryServersJobsAndLabelTheServer()
    {
        var calls = new Calls();
        var output = Run(calls, "Get-DbaXAgentJob -Server sql01, sql02 -Name '*backup*'");

        Assert.Equal(new[] { "sql01:", "sql02:" }, calls.JobQueries);
        Assert.Equal(
            new[] { "sql01 Full backup", "sql02 Full backup" },
            output.Select(item => $"{item.Properties["SqlInstance"].Value} {item.Properties["Name"].Value}"));
    }

    [Fact]
    public void ExactNames_AreReadOneByOneOnTheServer()
    {
        var calls = new Calls();
        var output = Run(calls, "Get-DbaXAgentJob -Server sql01 -Name 'Full backup', 'Cleanup' -ExcludeDisabled");

        Assert.Equal(new[] { "sql01:Full backup", "sql01:Cleanup" }, calls.JobQueries);
        Assert.False(calls.IncludeDisabled);
        Assert.Equal(2, output.Count);
    }

    [Fact]
    public void DatabaseUsers_ReadTheRequestedDatabase()
    {
        var calls = new Calls();
        Run(calls, "Get-DbaXDatabaseUser -Server sql01 -Database AppDb");

        Assert.Equal("AppDb", new SqlConnectionStringBuilder(calls.LastConnectionString).InitialCatalog);
    }

    [Fact]
    public void Logins_LeaveOutServerRoles()
    {
        var server = new PrincipalSqlServer();

        var logins = server.GetSqlServerLogins("Server=sql01;Database=master;Integrated Security=True");

        Assert.Equal(new[] { "app_login" }, logins.Select(login => login.Name));
    }

    [Fact]
    public void PipedJobs_StartOnTheirOwnServer()
    {
        var calls = new Calls();
        var output = Run(calls, "Get-DbaXAgentJob -Server sql01, sql02 -Name 'Full*' | Start-DbaXAgentJob -Wait");

        Assert.Equal(new[] { "sql01:Full backup:True", "sql02:Full backup:True" }, calls.Starts);
        Assert.Equal(2, output.Count);
        Assert.All(output, item => Assert.Equal(SqlServerAgentJobOutcome.Succeeded, item.Properties["Outcome"].Value));
    }

    [Fact]
    public void WhatIf_StartsNothing()
    {
        var calls = new Calls();
        var output = Run(calls, "Start-DbaXAgentJob -Server sql01 -Name 'Full backup' -WhatIf");

        Assert.Empty(calls.Starts);
        Assert.Empty(output);
    }

    [Fact]
    public void AFailingJob_DoesNotStopTheNextOne()
    {
        var calls = new Calls();
        using var powerShell = PowerShell.Create(CreateState());
        DbaXSqlServerConnectionCmdlet.ConnectionClientFactory = () => new FakeSqlServer(calls);
        try
        {
            powerShell.AddScript("Start-DbaXAgentJob -Server sql01 -Name 'Missing', 'Cleanup'");
            var output = powerShell.Invoke();

            var error = Assert.Single(powerShell.Streams.Error);
            Assert.Contains("Missing", error.Exception.Message, StringComparison.Ordinal);
            Assert.Equal("Cleanup", Assert.Single(output).Properties["Name"].Value);
        }
        finally
        {
            DbaXSqlServerConnectionCmdlet.ConnectionClientFactory = () => new SqlServer();
        }
    }

    private static List<PSObject> Run(Calls calls, string script)
    {
        DbaXSqlServerConnectionCmdlet.ConnectionClientFactory = () => new FakeSqlServer(calls);
        try
        {
            using var powerShell = PowerShell.Create(CreateState());
            powerShell.AddScript(script);
            var output = powerShell.Invoke().ToList();
            Assert.False(powerShell.HadErrors, string.Join(Environment.NewLine, powerShell.Streams.Error.Select(e => e.ToString())));
            return output;
        }
        finally
        {
            DbaXSqlServerConnectionCmdlet.ConnectionClientFactory = () => new SqlServer();
        }
    }

    private static InitialSessionState CreateState()
    {
        var state = InitialSessionState.CreateDefault();
        state.Commands.Add(new SessionStateCmdletEntry("Get-DbaXAgentJob", typeof(CmdletGetDbaXAgentJob), null));
        state.Commands.Add(new SessionStateCmdletEntry("Get-DbaXDatabaseUser", typeof(CmdletGetDbaXDatabaseUser), null));
        state.Commands.Add(new SessionStateCmdletEntry("Start-DbaXAgentJob", typeof(CmdletStartDbaXAgentJob), null));
        return state;
    }

    private sealed class Calls
    {
        internal List<string> JobQueries { get; } = new();
        internal List<string> Starts { get; } = new();
        internal bool IncludeDisabled { get; set; } = true;
        internal string LastConnectionString { get; set; } = string.Empty;
    }

    private sealed class FakeSqlServer(Calls calls) : SqlServer
    {
        private static readonly string[] Jobs = { "Full backup", "Cleanup", "Index maintenance" };

        public override IReadOnlyList<SqlServerAgentJobInfo> GetSqlServerAgentJobs(string connectionString, string? jobName = null, bool includeDisabled = true)
        {
            calls.JobQueries.Add($"{DataSource(connectionString)}:{jobName}");
            calls.IncludeDisabled = includeDisabled;
            return Jobs.Where(job => jobName is null || job == jobName)
                .Select(job => new SqlServerAgentJobInfo { Name = job, Enabled = true })
                .ToList();
        }

        public override IReadOnlyList<SqlServerPrincipalInfo> GetSqlServerDatabaseUsers(string connectionString, string? name = null, bool includeSystem = false)
        {
            calls.LastConnectionString = connectionString;
            return Array.Empty<SqlServerPrincipalInfo>();
        }

        public override Task<SqlServerAgentJobRun> StartSqlServerAgentJobAsync(string connectionString, string jobName, string? stepName = null,
            bool wait = false, TimeSpan? pollInterval = null, CancellationToken cancellationToken = default)
        {
            if (!Jobs.Contains(jobName))
            {
                throw new ArgumentException($"SQL Server Agent job '{jobName}' was not found.", nameof(jobName));
            }

            calls.Starts.Add($"{DataSource(connectionString)}:{jobName}:{wait}");
            return Task.FromResult(new SqlServerAgentJobRun
            {
                Name = jobName,
                Outcome = wait ? SqlServerAgentJobOutcome.Succeeded : SqlServerAgentJobOutcome.Started
            });
        }

        private static string DataSource(string connectionString) => new SqlConnectionStringBuilder(connectionString).DataSource;
    }

    private sealed class PrincipalSqlServer : SqlServer
    {
        public override IReadOnlyList<SqlServerPrincipalInfo> GetSqlServerServerPrincipals(string connectionString, string? name = null, bool includeSystem = false)
            => new[]
            {
                new SqlServerPrincipalInfo { Name = "app_login", Type = "S" },
                new SqlServerPrincipalInfo { Name = "sysadmin", Type = "R" }
            };
    }
}
