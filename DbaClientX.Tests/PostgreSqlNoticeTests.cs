using System.Management.Automation;
using System.Management.Automation.Runspaces;
using DBAClientX;
using DBAClientX.PowerShell;
using Npgsql;

namespace DbaClientX.Tests;

public class PostgreSqlNoticeTests
{
    private const string RaiseNotices = "DO $$ BEGIN RAISE NOTICE 'step % done', 1; RAISE WARNING 'disk almost full'; END $$;";

    [Fact]
    public void Notice_ReadsLikePrintOutput()
    {
        var message = DBAClientX.PostgreSql.CreateProviderMessage(new PostgresNotice(severity: "NOTICE", invariantSeverity: "NOTICE", sqlState: "00000", messageText: "step 1 done"));

        Assert.Equal("step 1 done", message.ToString());
        Assert.Equal("NOTICE", message.Severity);
        Assert.Equal("00000", message.SqlState);
    }

    [Fact]
    public void Warning_KeepsItsSeverity()
    {
        var message = DBAClientX.PostgreSql.CreateProviderMessage(
            new PostgresNotice(severity: "WARNUNG", invariantSeverity: "WARNING", sqlState: "01000", messageText: "disk almost full", hint: "Free some space."));

        Assert.Equal("WARNING 01000" + Environment.NewLine + "disk almost full" + Environment.NewLine + "HINT: Free some space.", message.ToString());
    }

    [Fact]
    [Trait("Category", "LiveProvider")]
    public async Task LiveNotices_ReachProviderMessageReceived()
    {
        var connectionString = LiveConnectionString();
        using var postgreSql = new DBAClientX.PostgreSql();
        var messages = new List<string>();
        postgreSql.ProviderMessageReceived += (_, e) => messages.Add(e.Message.ToString());

        postgreSql.ExecuteNonQuery(connectionString, RaiseNotices);
        await postgreSql.ExecuteNonQueryAsync(connectionString, RaiseNotices);

        Assert.Equal(
            new[] { "step 1 done", "WARNING 01000" + Environment.NewLine + "disk almost full" },
            messages.Take(2));
        Assert.Equal(4, messages.Count);
    }

    [Fact]
    [Trait("Category", "LiveProvider")]
    public void LiveNotices_AreWrittenToVerbose()
    {
        var builder = new NpgsqlConnectionStringBuilder(LiveConnectionString());
        var state = InitialSessionState.CreateDefault();
        state.Commands.Add(new SessionStateCmdletEntry("Invoke-DbaXPostgreSqlNonQuery", typeof(CmdletInvokeDbaXPostgreSqlNonQuery), null));
        using var powerShell = PowerShell.Create(state);
        powerShell.AddCommand("Invoke-DbaXPostgreSqlNonQuery")
            .AddParameter("Server", builder.Port == 5432 ? builder.Host : $"{builder.Host}:{builder.Port}")
            .AddParameter("Database", builder.Database)
            .AddParameter("Username", builder.Username)
            .AddParameter("Password", builder.Password)
            .AddParameter("Query", RaiseNotices)
            .AddParameter("Verbose");

        powerShell.Invoke();

        Assert.False(powerShell.HadErrors, string.Join(Environment.NewLine, powerShell.Streams.Error.Select(e => e.ToString())));
        Assert.Contains(powerShell.Streams.Verbose, record => record.Message == "step 1 done");
    }

    private static string LiveConnectionString()
    {
        var connectionString = Environment.GetEnvironmentVariable("DBACLIENTX_POSTGRESQL_TEST_CONNECTION");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(connectionString), "Set DBACLIENTX_POSTGRESQL_TEST_CONNECTION to an isolated PostgreSQL database.");
        return connectionString!;
    }
}
