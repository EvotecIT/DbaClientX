using System;

namespace DBAClientX.SqlServerManagement;

/// <summary>Outcome of a SQL Server Agent job run, as recorded in msdb job history.</summary>
public enum SqlServerAgentJobOutcome
{
    /// <summary>The job was started and not waited for, so its outcome is not known yet.</summary>
    Started,

    /// <summary>The job finished successfully.</summary>
    Succeeded,

    /// <summary>The job failed.</summary>
    Failed,

    /// <summary>The job is retrying a step.</summary>
    Retry,

    /// <summary>The job was cancelled.</summary>
    Canceled,

    /// <summary>
    /// The run's outcome could not be read: its history row did not appear, SQL Server Agent restarted, or another run
    /// of the job started before the outcome was read.
    /// </summary>
    Unknown
}

/// <summary>A SQL Server Agent job started by DbaClientX.</summary>
public sealed class SqlServerAgentJobRun
{
    /// <summary>Job identifier.</summary>
    public Guid JobId { get; set; }

    /// <summary>Job name.</summary>
    public string Name { get; set; } = string.Empty;

    /// <summary>Step the job started at, or null for the job's start step.</summary>
    public string? StepName { get; set; }

    /// <summary>Server time when the start was requested.</summary>
    public DateTime RequestedAt { get; set; }

    /// <summary>When the job started running, when it was waited for.</summary>
    public DateTime? StartedAt { get; set; }

    /// <summary>When the job finished, when it was waited for.</summary>
    public DateTime? FinishedAt { get; set; }

    /// <summary>How long the job ran, when it was waited for.</summary>
    public TimeSpan? Duration => StartedAt.HasValue && FinishedAt.HasValue ? FinishedAt - StartedAt : null;

    /// <summary>Outcome of the run.</summary>
    public SqlServerAgentJobOutcome Outcome { get; set; }

    /// <summary>Job history message for the run, when it was waited for.</summary>
    public string? Message { get; set; }
}
