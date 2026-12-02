using DBAClientX;

namespace DbaClientX.Tests;

public class SqlServerScriptRunnerTests
{
    private static readonly string[] Script = { "USE Reporting", "UPDATE dbo.Totals SET Done = 1" };

    private static SqlServerConnectionSettings[] Servers(params string[] names)
        => names.Select(name => new SqlServerConnectionSettings(name)).ToArray();

    [Fact]
    public async Task Script_IsConfirmedOncePerServerAndSharesOneSession()
    {
        var log = new RunLog();
        var confirmed = new List<string>();
        var runner = log.CreateRunner();
        runner.ConfirmScript = (server, count) => { confirmed.Add($"{server}:{count}"); return true; };

        await runner.RunAsync(Servers("sql01", "sql02"), Script, log.RunAsync);

        Assert.Equal(new[] { "sql01:2", "sql02:2" }, confirmed);
        Assert.Equal(new[] { "sql01", "sql02" }, log.Sessions);
        Assert.Equal(new[] { "sql01 1 USE Reporting", "sql01 2 UPDATE dbo.Totals SET Done = 1",
            "sql02 1 USE Reporting", "sql02 2 UPDATE dbo.Totals SET Done = 1" }, log.Batches);
        Assert.All(log.Clients, c => Assert.True(c.Disposed));
        Assert.Equal(log.BatchClients[0], log.BatchClients[1]);
        Assert.NotEqual(log.BatchClients[1], log.BatchClients[2]);
    }

    [Fact]
    public async Task DeclinedScript_SkipsTheServerWithoutConnecting()
    {
        var log = new RunLog();
        var runner = log.CreateRunner();
        runner.ConfirmScript = (server, _) => server != "sql01";

        await runner.RunAsync(Servers("sql01", "sql02"), Script, log.RunAsync);

        Assert.Equal(new[] { "sql02" }, log.Sessions);
        Assert.DoesNotContain(log.Batches, b => b.StartsWith("sql01", StringComparison.Ordinal));
    }

    [Fact]
    public async Task FailedBatch_StopsThatServerAndTheNextServerRuns()
    {
        var log = new RunLog { FailOn = "sql01 1" };
        var runner = log.CreateRunner();

        await runner.RunAsync(Servers("sql01", "sql02"), Script, log.RunAsync);

        Assert.Equal(new[] { "sql01 1 USE Reporting", "sql02 1 USE Reporting", "sql02 2 UPDATE dbo.Totals SET Done = 1" }, log.Batches);
        Assert.All(log.Clients, c => Assert.True(c.Disposed));
    }

    [Fact]
    public async Task SessionThatCannotOpen_IsReportedForThatServerOnly()
    {
        var log = new RunLog { FailSessionFor = "bad" };
        var failures = new List<string>();
        var runner = log.CreateRunner();
        runner.ServerFailed = (server, ex) => failures.Add($"{server}: {ex.Message}");

        await runner.RunAsync(Servers("bad", "good"), Script, log.RunAsync);

        Assert.Equal(new[] { "bad: login failed" }, failures);
        Assert.Equal(2, log.Batches.Count(b => b.StartsWith("good", StringComparison.Ordinal)));
        Assert.All(log.Clients, c => Assert.True(c.Disposed));
    }

    [Fact]
    public async Task FailureWithoutHandler_Propagates()
    {
        var log = new RunLog { FailSessionFor = "bad" };

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            log.CreateRunner().RunAsync(Servers("bad", "good"), Script, log.RunAsync));
        Assert.Empty(log.Batches);
    }

    [Fact]
    public async Task CancelledRun_PropagatesInsteadOfBeingReportedAsAServerFailure()
    {
        var log = new RunLog();
        var failures = new List<string>();
        using var cancellation = new CancellationTokenSource();
        var runner = log.CreateRunner();
        runner.ServerFailed = (server, ex) => failures.Add(server);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            runner.RunAsync(Servers("sql01", "sql02"), Script, batch =>
            {
                cancellation.Cancel();
                cancellation.Token.ThrowIfCancellationRequested();
                return Task.FromResult(true);
            }, cancellation.Token));

        Assert.Empty(failures);
        Assert.Equal(new[] { "sql01" }, log.Sessions);
        Assert.All(log.Clients, c => Assert.True(c.Disposed));
    }

    [Fact]
    public async Task SingleBatch_IsLeftToTheCallerToConfirmAndOpensNoSession()
    {
        var log = new RunLog();
        var runner = log.CreateRunner();
        runner.ConfirmScript = (_, _) => throw new InvalidOperationException("A single batch is not a script.");

        await runner.RunAsync(Servers("sql01"), new[] { "SELECT 1" }, log.RunAsync);

        Assert.Empty(log.Sessions);
        Assert.Equal(new[] { "sql01 1 SELECT 1" }, log.Batches);
        Assert.False(log.LastConfirmed);
        Assert.True(Assert.Single(log.Clients).Disposed);
    }

    [Fact]
    public void Run_WithoutSharedSessionGivesEachBatchItsOwnClient()
    {
        var log = new RunLog();
        var runner = log.CreateRunner();
        runner.ShareSession = false;

        runner.Run(Servers("sql01"), Script, batch => log.RunAsync(batch).GetAwaiter().GetResult());

        Assert.Empty(log.Sessions);
        Assert.Equal(2, log.Clients.Count);
        Assert.All(log.Clients, c => Assert.True(c.Disposed));
    }

    [Fact]
    public void Run_StopsTheServerAfterAFailedBatch()
    {
        var log = new RunLog { FailOn = "sql01 1" };

        log.CreateRunner().Run(Servers("sql01", "sql02"), Script, batch => log.RunAsync(batch).GetAwaiter().GetResult());

        Assert.Equal(new[] { "sql01", "sql02" }, log.Sessions);
        Assert.Equal(3, log.Batches.Count);
    }

    [Fact]
    public void ReadScriptFiles_SplitsEveryFileInOrder()
    {
        var directory = Path.Combine(Path.GetTempPath(), "dbaclientx-script-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(directory);
        try
        {
            var first = Path.Combine(directory, "1.sql");
            var second = Path.Combine(directory, "2.sql");
            File.WriteAllText(first, "SELECT 1\nGO\nSELECT 2");
            File.WriteAllText(second, "SELECT 3");

            var batches = SqlServerScriptRunner.ReadScriptFiles(new[] { first, second });

            Assert.Equal(new[] { "SELECT 1", "SELECT 2", "SELECT 3" }, batches.Select(b => b.Trim()));
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    private sealed class RunLog
    {
        internal string? FailOn { get; init; }
        internal string? FailSessionFor { get; init; }
        internal List<string> Sessions { get; } = new();
        internal List<string> Batches { get; } = new();
        internal List<RecordingSqlServer> Clients { get; } = new();
        internal List<int> BatchClients { get; } = new();
        internal bool LastConfirmed { get; private set; }

        internal SqlServerScriptRunner CreateRunner()
            => new(() =>
            {
                var client = new RecordingSqlServer(this, Clients.Count);
                Clients.Add(client);
                return client;
            });

        internal Task<bool> RunAsync(SqlServerScriptBatch batch)
        {
            Batches.Add($"{batch.Server} {batch.Number} {batch.Text}");
            BatchClients.Add(((RecordingSqlServer)batch.Client).Id);
            LastConfirmed = batch.ScriptConfirmed;
            return Task.FromResult(FailOn != $"{batch.Server} {batch.Number}");
        }

        internal void SessionStarted(string connectionString)
        {
            connectionString = new Microsoft.Data.SqlClient.SqlConnectionStringBuilder(connectionString).DataSource;
            if (connectionString == FailSessionFor)
            {
                throw new InvalidOperationException("login failed");
            }

            Sessions.Add(connectionString);
        }
    }

    private sealed class RecordingSqlServer(RunLog log, int id) : SqlServer
    {
        internal int Id { get; } = id;
        internal bool Disposed { get; private set; }

        public override void BeginSession(string connectionString) => log.SessionStarted(connectionString);

        public override Task BeginSessionAsync(string connectionString, CancellationToken cancellationToken = default)
        {
            log.SessionStarted(connectionString);
            return Task.CompletedTask;
        }

        protected override void Dispose(bool disposing)
        {
            Disposed = true;
            base.Dispose(disposing);
        }
    }
}
