using DBAClientX.SqlServerManagement;

namespace DbaClientX.Tests;

public class SqlServerAgentJobRunTrackerTests
{
    private static readonly DateTime Requested = new(2026, 12, 3, 10, 0, 0);

    [Fact]
    public void Run_IsFollowedUntilItsHistoryIsWritten()
    {
        var run = NewRun();
        var tracker = new SqlServerAgentJobRunTracker(run);

        Assert.False(tracker.Observe(null));
        Assert.False(tracker.Observe(Row(session: 7, requested: Requested.AddSeconds(-30), finished: Requested.AddSeconds(-1), status: 0)));
        Assert.False(tracker.Observe(Row(session: 7, requested: Requested)));
        Assert.True(tracker.Observe(Row(session: 7, requested: Requested, finished: Requested.AddSeconds(5), status: 1, message: "The job succeeded.")));

        Assert.Equal(SqlServerAgentJobOutcome.Succeeded, run.Outcome);
        Assert.Equal("The job succeeded.", run.Message);
        Assert.Equal(TimeSpan.FromSeconds(4), run.Duration);
    }

    [Fact]
    public void AgentRestart_EndsTheWaitWithAnUnknownOutcome()
    {
        var run = NewRun();
        var tracker = new SqlServerAgentJobRunTracker(run);

        Assert.False(tracker.Observe(Row(session: 7, requested: Requested)));
        Assert.True(tracker.Observe(Row(session: 8, requested: null)));

        Assert.Equal(SqlServerAgentJobOutcome.Unknown, run.Outcome);
        Assert.Contains("restarted", run.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void LaterRun_IsNotReportedAsThisRun()
    {
        var run = NewRun();
        var tracker = new SqlServerAgentJobRunTracker(run);

        Assert.False(tracker.Observe(Row(session: 7, requested: Requested)));
        Assert.True(tracker.Observe(Row(session: 7, requested: Requested.AddMinutes(1), finished: Requested.AddMinutes(2), status: 1)));

        Assert.Equal(SqlServerAgentJobOutcome.Unknown, run.Outcome);
        Assert.Contains("Another run", run.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void MissingHistory_IsUnknownAfterTheAllowedChecks()
    {
        var run = NewRun();
        var tracker = new SqlServerAgentJobRunTracker(run);
        var stopped = Row(session: 7, requested: Requested, finished: Requested.AddSeconds(1));

        for (var check = 1; check < SqlServerAgentJobRunTracker.HistoryChecks; check++)
        {
            Assert.False(tracker.Observe(stopped));
        }

        Assert.True(tracker.Observe(stopped));
        Assert.Equal(SqlServerAgentJobOutcome.Unknown, run.Outcome);
    }

    private static SqlServerAgentJobRun NewRun()
        => new() { Name = "Nightly", RequestedAt = Requested, Outcome = SqlServerAgentJobOutcome.Started };

    private static SqlServerAgentJobActivity Row(int session, DateTime? requested, DateTime? finished = null, int? status = null, string? message = null)
        => new(session, requested, requested?.AddSeconds(1), finished, status, message);
}
