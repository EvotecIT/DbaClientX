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
    /// <param name="wait">Waits for the run to finish and reads its outcome from job history.</param>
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
            "SELECT j.job_id, GETDATE() FROM msdb.dbo.sysjobs AS j WHERE j.name = @jobName;",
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

        // History is written as the run stops; allow a few checks for it before reporting the outcome as unknown.
        var historyChecks = 0;
        while (true)
        {
            await Task.Delay(interval, cancellationToken).ConfigureAwait(false);
            var activity = await QueryAsListAsync(
                connectionString,
                SqlServerAgentJobActivityQuery,
                static record => (
                    StartedAt: record.IsDBNull(0) ? (DateTime?)null : record.GetDateTime(0),
                    FinishedAt: record.IsDBNull(1) ? (DateTime?)null : record.GetDateTime(1),
                    Status: record.IsDBNull(2) ? (int?)null : record.GetInt32(2),
                    Message: record.IsDBNull(3) ? null : record.GetString(3)),
                new Dictionary<string, object?> { ["@jobId"] = run.JobId, ["@requestedAt"] = run.RequestedAt },
                cancellationToken: cancellationToken).ConfigureAwait(false);
            if (activity.Count == 0 || activity[0].FinishedAt is null)
            {
                continue;
            }

            if (activity[0].Status is null && ++historyChecks < 5)
            {
                continue;
            }

            run.StartedAt = activity[0].StartedAt;
            run.FinishedAt = activity[0].FinishedAt;
            run.Message = activity[0].Message;
            run.Outcome = activity[0].Status switch
            {
                0 => SqlServerAgentJobOutcome.Failed,
                1 => SqlServerAgentJobOutcome.Succeeded,
                2 => SqlServerAgentJobOutcome.Retry,
                3 => SqlServerAgentJobOutcome.Canceled,
                _ => SqlServerAgentJobOutcome.Unknown
            };
            return run;
        }
    }

    /// <summary>
    /// The current Agent session's activity row for a job, once a run requested at or after @requestedAt has started,
    /// with the job outcome from history when the run has finished.
    /// </summary>
    private const string SqlServerAgentJobActivityQuery = @"
SELECT TOP (1)
    a.start_execution_date,
    a.stop_execution_date,
    h.run_status,
    h.message
FROM msdb.dbo.sysjobactivity AS a
LEFT JOIN msdb.dbo.sysjobhistory AS h ON h.instance_id = a.job_history_id
WHERE a.job_id = @jobId
  AND a.session_id = (SELECT MAX(s.session_id) FROM msdb.dbo.syssessions AS s)
  AND a.start_execution_date >= @requestedAt
ORDER BY a.start_execution_date DESC;";
}
