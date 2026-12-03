using System;
using System.Collections.Generic;
using System.Linq;

namespace DBAClientX.SqlServerManagement;

/// <summary>One row of <c>msdb.dbo.sp_help_jobactivity</c> for a job, reduced to what a waited run needs.</summary>
internal readonly struct SqlServerAgentJobActivity
{
    internal SqlServerAgentJobActivity(int sessionId, DateTime? runRequestedAt, DateTime? startedAt, DateTime? finishedAt, int? status, string? message, int? jobHistoryId = null)
    {
        JobHistoryId = jobHistoryId;
        SessionId = sessionId;
        RunRequestedAt = runRequestedAt;
        StartedAt = startedAt;
        FinishedAt = finishedAt;
        Status = status;
        Message = message;
    }

    internal int SessionId { get; }

    internal DateTime? RunRequestedAt { get; }

    internal DateTime? StartedAt { get; }

    internal DateTime? FinishedAt { get; }

    internal int? Status { get; }

    internal string? Message { get; }

    /// <summary>The job history entry (<c>instance_id</c>) of the run's outcome, once it is written.</summary>
    internal int? JobHistoryId { get; }
}

/// <summary>
/// Follows one run accepted by <c>sp_start_job</c>. Job activity shows only the job's latest run, so the outcome is
/// read only when job history shows exactly one run since the start request; an Agent restart or a second run makes
/// the outcome unknown rather than another run's.
/// </summary>
internal sealed class SqlServerAgentJobRunTracker
{
    /// <summary>Checks allowed for the history row after the run has stopped, before the outcome is unknown.</summary>
    internal const int HistoryChecks = 5;

    private readonly SqlServerAgentJobRun _run;
    private readonly int? _historyIdAtStart;
    private int? _sessionId;
    private int _historyChecks;

    /// <param name="run">The run to complete.</param>
    /// <param name="sessionAtStart">The Agent session read before the job was started, when there was one.</param>
    /// <param name="historyIdAtStart">
    /// The history entry of the job's latest finished run, read before the job was started. That run is never this one,
    /// even when it was requested in the same second.
    /// </param>
    internal SqlServerAgentJobRunTracker(SqlServerAgentJobRun run, int? sessionAtStart, int? historyIdAtStart = null)
    {
        _run = run ?? throw new ArgumentNullException(nameof(run));
        _sessionId = sessionAtStart;
        _historyIdAtStart = historyIdAtStart;
    }

    /// <summary>
    /// Whether job activity shows a run requested at or after the start request that has stopped, so job history
    /// is needed to settle it.
    /// </summary>
    internal bool HasStopped(SqlServerAgentJobActivity? activity)
        => activity is { } row
            && (_sessionId is null || row.SessionId == _sessionId)
            && row.RunRequestedAt >= RequestedSecond
            && row.FinishedAt is not null
            && !IsRunBeforeStart(row.JobHistoryId);

    /// <summary>
    /// The start request to the whole second. Agent records <c>run_requested_date</c> and job history without
    /// fractions of a second, so a run requested in the same second must still match.
    /// </summary>
    private DateTime RequestedSecond => _run.RequestedAt.AddTicks(-(_run.RequestedAt.Ticks % TimeSpan.TicksPerSecond));

    /// <summary>
    /// Reads one poll. Returns <see langword="true"/> when the run's outcome is settled and written to the run.
    /// </summary>
    /// <param name="activity">The job's activity row, if any.</param>
    /// <param name="runsSinceRequest">
    /// Outcomes (<c>run_status</c>) of the job runs history records as started since the start request, read when
    /// <see cref="HasStopped"/> is true; otherwise null.
    /// </param>
    internal bool Observe(SqlServerAgentJobActivity? activity, IReadOnlyList<int>? runsSinceRequest)
    {
        if (activity is not { } row)
        {
            return false;
        }

        // The session is compared before anything else: after a restart the row may not name a request at all.
        if (_sessionId is null)
        {
            _sessionId = row.SessionId;
        }
        else if (row.SessionId != _sessionId)
        {
            return Settle(row: null, status: null, "SQL Server Agent restarted before the run finished.");
        }

        if (!HasStopped(row) || runsSinceRequest is null)
        {
            return false;
        }

        if (runsSinceRequest.Count > 1)
        {
            return Settle(row: null, status: null, "Another run of the job started before this run's outcome was read.");
        }

        var status = row.Status ?? runsSinceRequest.Cast<int?>().FirstOrDefault();
        if ((runsSinceRequest.Count == 0 || status is null) && ++_historyChecks < HistoryChecks)
        {
            // History is written as the run stops; allow a few checks for it.
            return false;
        }

        return Settle(row, runsSinceRequest.Count == 1 ? status : null, row.Message);
    }

    /// <summary>
    /// Reads the start time job history records as <c>run_date</c> (yyyymmdd) and <c>run_time</c> (hhmmss).
    /// </summary>
    internal static DateTime ReadHistoryStart(int runDate, int runTime)
        => new DateTime(runDate / 10000, runDate / 100 % 100, runDate % 100)
            .AddHours(runTime / 10000)
            .AddMinutes(runTime / 100 % 100)
            .AddSeconds(runTime % 100);

    /// <summary>
    /// Whether the history entry <paramref name="instanceId"/>, recorded as started at <paramref name="historyStart"/>,
    /// is a run since the start request. History keeps whole seconds, so the request time is compared to the second,
    /// and the run that had finished before the start is left out by its entry.
    /// </summary>
    internal bool IsRunSinceRequest(int instanceId, DateTime historyStart)
        => historyStart >= RequestedSecond && !IsRunBeforeStart(instanceId);

    private bool IsRunBeforeStart(int? historyId)
        => historyId is not null && _historyIdAtStart is not null && historyId <= _historyIdAtStart;

    private bool Settle(SqlServerAgentJobActivity? row, int? status, string? message)
    {
        if (row is { } finished)
        {
            _run.StartedAt = finished.StartedAt;
            _run.FinishedAt = finished.FinishedAt;
        }

        _run.Message = message;
        _run.Outcome = status switch
        {
            0 => SqlServerAgentJobOutcome.Failed,
            1 => SqlServerAgentJobOutcome.Succeeded,
            2 => SqlServerAgentJobOutcome.Retry,
            3 => SqlServerAgentJobOutcome.Canceled,
            _ => SqlServerAgentJobOutcome.Unknown
        };
        return true;
    }
}
