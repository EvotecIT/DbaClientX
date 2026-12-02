using System;

namespace DBAClientX.SqlServerManagement;

/// <summary>One row of <c>msdb.dbo.sp_help_jobactivity</c> for a job, reduced to what a waited run needs.</summary>
internal readonly struct SqlServerAgentJobActivity
{
    internal SqlServerAgentJobActivity(int sessionId, DateTime? runRequestedAt, DateTime? startedAt, DateTime? finishedAt, int? status, string? message)
    {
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
}

/// <summary>
/// Follows one run accepted by <c>sp_start_job</c> through job activity: it pins the run by Agent session and
/// request time on first sight, so a restart or a later run of the same job is reported instead of followed.
/// </summary>
internal sealed class SqlServerAgentJobRunTracker
{
    /// <summary>Checks allowed for the history row after the run has stopped, before the outcome is unknown.</summary>
    internal const int HistoryChecks = 5;

    private readonly SqlServerAgentJobRun _run;
    private int? _sessionId;
    private DateTime? _runRequestedAt;
    private int _historyChecks;

    internal SqlServerAgentJobRunTracker(SqlServerAgentJobRun run)
        => _run = run ?? throw new ArgumentNullException(nameof(run));

    /// <summary>
    /// Reads one poll. Returns <see langword="true"/> when the run's outcome is settled and written to the run.
    /// </summary>
    internal bool Observe(SqlServerAgentJobActivity? activity)
    {
        if (activity is not { } row)
        {
            return false;
        }

        if (_sessionId is null)
        {
            // Not seen yet: only a run requested at or after our start request can be ours.
            if (row.RunRequestedAt is null || row.RunRequestedAt < _run.RequestedAt)
            {
                return false;
            }

            _sessionId = row.SessionId;
            _runRequestedAt = row.RunRequestedAt;
        }
        else if (row.SessionId != _sessionId)
        {
            return Settle(row: null, "SQL Server Agent restarted before the run finished.");
        }
        else if (row.RunRequestedAt != _runRequestedAt)
        {
            return Settle(row: null, "Another run of the job started before this run's outcome was read.");
        }

        if (row.FinishedAt is null)
        {
            return false;
        }

        if (row.Status is null && ++_historyChecks < HistoryChecks)
        {
            return false;
        }

        return Settle(row, row.Message);
    }

    private bool Settle(SqlServerAgentJobActivity? row, string? message)
    {
        if (row is { } finished)
        {
            _run.StartedAt = finished.StartedAt;
            _run.FinishedAt = finished.FinishedAt;
        }

        _run.Message = message;
        _run.Outcome = row?.Status switch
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
