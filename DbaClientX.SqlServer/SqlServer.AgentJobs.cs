using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DBAClientX.SqlServerManagement;

namespace DBAClientX;

public partial class SqlServer
{
    /// <summary>Lists SQL Server logins: server principals that can sign in, without server roles.</summary>
    /// <param name="connectionString">SQL Server connection string.</param>
    /// <param name="name">Optional exact login name.</param>
    /// <param name="includeSystem">Includes certificate-mapped system logins such as ##MS_PolicyEventProcessingLogin##.</param>
    public virtual IReadOnlyList<SqlServerPrincipalInfo> GetSqlServerLogins(
        string connectionString,
        string? name = null,
        bool includeSystem = false)
        => GetSqlServerServerPrincipals(connectionString, name, includeSystem)
            .Where(static principal => !string.Equals(principal.Type, "R", StringComparison.Ordinal))
            .ToList();

    /// <summary>Lists users of the connection's database, without database or application roles.</summary>
    /// <param name="connectionString">SQL Server connection string naming the database.</param>
    /// <param name="name">Optional exact user name.</param>
    /// <param name="includeSystem">Includes dbo, guest, INFORMATION_SCHEMA and sys.</param>
    public virtual IReadOnlyList<SqlServerPrincipalInfo> GetSqlServerDatabaseUsers(
        string connectionString,
        string? name = null,
        bool includeSystem = false)
        => GetSqlServerDatabasePrincipals(connectionString, name, includeSystem)
            .Where(static principal => !string.Equals(principal.Type, "R", StringComparison.Ordinal)
                && !string.Equals(principal.Type, "A", StringComparison.Ordinal))
            .ToList();

    /// <summary>
    /// Starts a SQL Server Agent job, and optionally waits until it finishes.
    /// </summary>
    /// <param name="connectionString">SQL Server connection string.</param>
    /// <param name="jobName">Exact job name.</param>
    /// <param name="stepName">Optional step to start at instead of the job's start step.</param>
    /// <param name="wait">
    /// Waits for the run to finish and reads its outcome from job history. The outcome is
    /// <see cref="SqlServerAgentJobOutcome.Unknown"/> when Agent restarts or another run of the job starts before it is read.
    /// </param>
    /// <param name="pollInterval">How often to check a run that is being waited for. Defaults to one second.</param>
    /// <param name="cancellationToken">
    /// Stops starting or waiting. Cancelling while waiting leaves the job running on the server.
    /// </param>
    /// <exception cref="ArgumentException">The job does not exist.</exception>
    public virtual async Task<SqlServerAgentJobRun> StartSqlServerAgentJobAsync(
        string connectionString,
        string jobName,
        string? stepName = null,
        bool wait = false,
        TimeSpan? pollInterval = null,
        CancellationToken cancellationToken = default)
    {
        ValidateConnectionString(connectionString);
        if (string.IsNullOrWhiteSpace(jobName))
        {
            throw new ArgumentException("A job name is required.", nameof(jobName));
        }

        var interval = pollInterval ?? TimeSpan.FromSeconds(1);
        if (interval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(pollInterval), "The poll interval must be greater than zero.");
        }

        var job = await QueryAsListAsync(
            connectionString,
            "SELECT j.job_id, GETDATE() FROM msdb.dbo.sysjobs_view AS j WHERE j.name = @jobName;",
            static record => (JobId: record.GetGuid(0), Now: record.GetDateTime(1)),
            new Dictionary<string, object?> { ["@jobName"] = jobName },
            cancellationToken: cancellationToken).ConfigureAwait(false);
        if (job.Count == 0)
        {
            throw new ArgumentException($"SQL Server Agent job '{jobName}' was not found.");
        }

        var run = new SqlServerAgentJobRun
        {
            JobId = job[0].JobId,
            Name = jobName,
            StepName = stepName,
            RequestedAt = job[0].Now,
            Outcome = SqlServerAgentJobOutcome.Started
        };

        // Activity is read before the start, so a restart before the first check is still noticed, and the run that
        // had already finished is not taken for this one when both were requested in the same second.
        var activityAtStart = wait
            ? await ReadSqlServerAgentJobActivityAsync(connectionString, run.JobId, cancellationToken).ConfigureAwait(false)
            : null;

        var startParameters = new Dictionary<string, object?> { ["@jobId"] = run.JobId };
        var start = "EXEC msdb.dbo.sp_start_job @job_id = @jobId";
        if (!string.IsNullOrWhiteSpace(stepName))
        {
            start += ", @step_name = @stepName";
            startParameters["@stepName"] = stepName;
        }

        await ExecuteNonQueryAsync(connectionString, start + ";", startParameters, cancellationToken: cancellationToken).ConfigureAwait(false);
        if (!wait)
        {
            return run;
        }

        // sp_help_jobactivity and sp_help_jobhistory are open to the SQL Agent roles that may start jobs.
        var tracker = new SqlServerAgentJobRunTracker(run, activityAtStart?.SessionId, activityAtStart?.JobHistoryId);
        while (true)
        {
            await Task.Delay(interval, cancellationToken).ConfigureAwait(false);
            var activity = await ReadSqlServerAgentJobActivityAsync(connectionString, run.JobId, cancellationToken).ConfigureAwait(false);
            IReadOnlyList<int>? runsSinceRequest = null;
            if (tracker.HasStopped(activity))
            {
                var history = await QueryAsListAsync(
                    connectionString,
                    "EXEC msdb.dbo.sp_help_jobhistory @job_id = @jobId, @step_id = 0, @start_run_date = @startDate, @mode = N'FULL';",
                    static record => (
                        InstanceId: Convert.ToInt32(record[record.GetOrdinal("instance_id")]),
                        Status: Convert.ToInt32(record[record.GetOrdinal("run_status")]),
                        Date: Convert.ToInt32(record[record.GetOrdinal("run_date")]),
                        Time: Convert.ToInt32(record[record.GetOrdinal("run_time")])),
                    new Dictionary<string, object?>
                    {
                        ["@jobId"] = run.JobId,
                        ["@startDate"] = run.RequestedAt.Year * 10000 + run.RequestedAt.Month * 100 + run.RequestedAt.Day
                    },
                    cancellationToken: cancellationToken).ConfigureAwait(false);
                runsSinceRequest = history
                    .Where(entry => tracker.IsRunSinceRequest(entry.InstanceId, SqlServerAgentJobRunTracker.ReadHistoryStart(entry.Date, entry.Time)))
                    .Select(static entry => entry.Status)
                    .ToList();
            }

            if (tracker.Observe(activity, runsSinceRequest))
            {
                return run;
            }
        }
    }

    private async Task<SqlServerAgentJobActivity?> ReadSqlServerAgentJobActivityAsync(
        string connectionString,
        Guid jobId,
        CancellationToken cancellationToken)
    {
        // The procedure returns the job's row in the current Agent session.
        var activity = await QueryAsListAsync(
            connectionString,
            "EXEC msdb.dbo.sp_help_jobactivity @job_id = @jobId;",
            static record => new SqlServerAgentJobActivity(
                Convert.ToInt32(record[record.GetOrdinal("session_id")]),
                ReadDateTime(record, "run_requested_date"),
                ReadDateTime(record, "start_execution_date"),
                ReadDateTime(record, "stop_execution_date"),
                record.IsDBNull(record.GetOrdinal("run_status")) ? null : Convert.ToInt32(record[record.GetOrdinal("run_status")]),
                record.IsDBNull(record.GetOrdinal("message")) ? null : record.GetString(record.GetOrdinal("message")),
                record.IsDBNull(record.GetOrdinal("job_history_id")) ? null : Convert.ToInt32(record[record.GetOrdinal("job_history_id")])),
            new Dictionary<string, object?> { ["@jobId"] = jobId },
            cancellationToken: cancellationToken).ConfigureAwait(false);
        return activity.Count == 0 ? null : activity[0];
    }

    private static DateTime? ReadDateTime(IDataRecord record, string column)
    {
        var ordinal = record.GetOrdinal(column);
        return record.IsDBNull(ordinal) ? null : record.GetDateTime(ordinal);
    }
}
