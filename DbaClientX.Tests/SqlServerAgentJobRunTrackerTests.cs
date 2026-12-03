using DBAClientX.SqlServerManagement;

namespace DbaClientX.Tests;

public class SqlServerAgentJobRunTrackerTests
{
    private static readonly DateTime Requested = new(2026, 12, 3, 10, 0, 0, 300);
    private static readonly int[] OneSuccess = { 1 };

    [Fact]
    public void Run_IsFollowedUntilItsHistoryIsWritten()
    {
        var run = NewRun();
        var tracker = new SqlServerAgentJobRunTracker(run, sessionAtStart: 7);
        var previous = Row(session: 7, requested: Requested.AddSeconds(-30), finished: Requested.AddSeconds(-1), status: 0);
        var finished = Row(session: 7, requested: Requested, finished: Requested.AddSeconds(5), status: 1, message: "The job succeeded.");

        Assert.False(tracker.Observe(null, null));
        Assert.False(tracker.HasStopped(previous));
        Assert.False(tracker.Observe(previous, null));
        Assert.False(tracker.Observe(Row(session: 7, requested: Requested), null));
        Assert.True(tracker.HasStopped(finished));
        Assert.True(tracker.Observe(finished, OneSuccess));

        Assert.Equal(SqlServerAgentJobOutcome.Succeeded, run.Outcome);
        Assert.Equal("The job succeeded.", run.Message);
        Assert.Equal(TimeSpan.FromSeconds(4), run.Duration);
    }

    [Fact]
    public void RunRequestedInTheSameWholeSecond_IsFollowed()
    {
        // Agent stores run_requested_date without milliseconds, so the row reads earlier than the request.
        var run = NewRun();
        var tracker = new SqlServerAgentJobRunTracker(run, sessionAtStart: 7);
        var wholeSecond = new DateTime(2026, 12, 3, 10, 0, 0);
        var finished = Row(session: 7, requested: wholeSecond, finished: wholeSecond.AddSeconds(8), status: 1, message: "The job succeeded.");

        Assert.True(tracker.HasStopped(finished));
        Assert.True(tracker.Observe(finished, OneSuccess));
        Assert.Equal(SqlServerAgentJobOutcome.Succeeded, run.Outcome);
    }

    [Fact]
    public void RunFinishedInTheSameSecondBeforeTheStart_IsNotThisRun()
    {
        // The previous run was requested and finished in the request's second, before this run was started.
        var run = NewRun();
        var tracker = new SqlServerAgentJobRunTracker(run, sessionAtStart: 7, historyIdAtStart: 41);
        var wholeSecond = new DateTime(2026, 12, 3, 10, 0, 0);
        var previous = Row(session: 7, requested: wholeSecond, finished: wholeSecond, status: 0, historyId: 41);
        var finished = Row(session: 7, requested: wholeSecond, finished: wholeSecond.AddSeconds(3), status: 1, historyId: 42);

        Assert.False(tracker.HasStopped(previous));
        Assert.False(tracker.Observe(previous, null));
        Assert.False(tracker.IsRunSinceRequest(41, wholeSecond));
        Assert.True(tracker.IsRunSinceRequest(42, wholeSecond));
        Assert.True(tracker.HasStopped(finished));
        Assert.True(tracker.Observe(finished, OneSuccess));
        Assert.Equal(SqlServerAgentJobOutcome.Succeeded, run.Outcome);
    }

    [Fact]
    public void RunFinishedBeforeTheFirstCheck_IsReported()
    {
        var run = NewRun();
        var tracker = new SqlServerAgentJobRunTracker(run, sessionAtStart: 7);

        Assert.True(tracker.Observe(Row(session: 7, requested: Requested, finished: Requested.AddSeconds(1), status: 0), new[] { 0 }));

        Assert.Equal(SqlServerAgentJobOutcome.Failed, run.Outcome);
    }

    [Fact]
    public void AgentRestartBeforeTheFirstCheck_EndsTheWaitWithAnUnknownOutcome()
    {
        var run = NewRun();
        var tracker = new SqlServerAgentJobRunTracker(run, sessionAtStart: 7);
        var newSession = Row(session: 8, requested: null);

        Assert.False(tracker.HasStopped(newSession));
        Assert.True(tracker.Observe(newSession, null));

        Assert.Equal(SqlServerAgentJobOutcome.Unknown, run.Outcome);
        Assert.Contains("restarted", run.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void LaterRunFinishedBeforeTheFirstCheck_IsNotReportedAsThisRun()
    {
        // This run failed and a later run succeeded before the first check: activity shows only the later run.
        var run = NewRun();
        var tracker = new SqlServerAgentJobRunTracker(run, sessionAtStart: 7);

        Assert.True(tracker.Observe(
            Row(session: 7, requested: Requested.AddMinutes(1), finished: Requested.AddMinutes(2), status: 1),
            new[] { 0, 1 }));

        Assert.Equal(SqlServerAgentJobOutcome.Unknown, run.Outcome);
        Assert.Contains("Another run", run.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void MissingHistory_IsUnknownAfterTheAllowedChecks()
    {
        var run = NewRun();
        var tracker = new SqlServerAgentJobRunTracker(run, sessionAtStart: null);
        var stopped = Row(session: 7, requested: Requested, finished: Requested.AddSeconds(1));

        for (var check = 1; check < SqlServerAgentJobRunTracker.HistoryChecks; check++)
        {
            Assert.False(tracker.Observe(stopped, Array.Empty<int>()));
        }

        Assert.True(tracker.Observe(stopped, Array.Empty<int>()));
        Assert.Equal(SqlServerAgentJobOutcome.Unknown, run.Outcome);
    }

    [Theory]
    [InlineData(20261203, 100000, true)]
    [InlineData(20261203, 95959, false)]
    [InlineData(20261204, 0, true)]
    public void HistoryStart_IsComparedToTheRequestToTheSecond(int runDate, int runTime, bool expected)
    {
        var tracker = new SqlServerAgentJobRunTracker(NewRun(), sessionAtStart: 7);

        Assert.Equal(expected, tracker.IsRunSinceRequest(1, SqlServerAgentJobRunTracker.ReadHistoryStart(runDate, runTime)));
    }

    private static SqlServerAgentJobRun NewRun()
        => new() { Name = "Nightly", RequestedAt = Requested, Outcome = SqlServerAgentJobOutcome.Started };

    private static SqlServerAgentJobActivity Row(int session, DateTime? requested, DateTime? finished = null, int? status = null, string? message = null, int? historyId = null)
        => new(session, requested, requested?.AddSeconds(1), finished, status, message, historyId);
}
