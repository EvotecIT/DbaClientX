using DBAClientX.SqlServerManagement;

namespace DBAClientX.PowerShell;

/// <summary>Starts SQL Server Agent jobs, and optionally waits for them to finish.</summary>
/// <para>Starts each job with msdb.dbo.sp_start_job. Without -Wait the result has Outcome Started and the job runs on in the background. With -Wait the cmdlet returns when the run finishes, with its outcome and history message. Stopping the command (Ctrl+C) stops waiting but leaves the job running.</para>
/// <para>SQL Server refuses to start a job that is already running; that is reported as an error for that job and the rest still start.</para>
/// <example>
/// <summary>Run a job and wait for the result.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Start-DbaXAgentJob -Server sql01 -Name 'Nightly ETL' -Wait</code>
/// <para>Returns when the job finishes. Outcome is Succeeded, Failed, Retry or Canceled.</para>
/// </example>
/// <example>
/// <summary>Start the jobs found by Get-DbaXAgentJob.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Get-DbaXAgentJob -Server sql01, sql02 -Name 'DatabaseBackup*' | Start-DbaXAgentJob -WhatIf</code>
/// <para>Shows which jobs would start on which server. Remove -WhatIf to start them.</para>
/// </example>
/// <example>
/// <summary>Start a job at a later step.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>Start-DbaXAgentJob -Server sql01 -Name 'Nightly ETL' -StepName 'Load warehouse' -Wait</code>
/// <para>Skips the steps before 'Load warehouse'.</para>
/// </example>
[Cmdlet(VerbsLifecycle.Start, "DbaXAgentJob", SupportsShouldProcess = true, ConfirmImpact = ConfirmImpact.Medium)]
[OutputType(typeof(SqlServerAgentJobRun))]
public sealed class CmdletStartDbaXAgentJob : DbaXSqlServerConnectionCmdlet
{
    /// <summary>
    /// One or more SQL Server instances: names, connection strings, or connections from New-DbaXConnection. Jobs from
    /// Get-DbaXAgentJob can be piped in; their SqlInstance and Name properties bind to -Server and -Name.
    /// </summary>
    [Parameter(Mandatory = true, Position = 0, ValueFromPipeline = true, ValueFromPipelineByPropertyName = true)]
    [Alias("SqlInstance", "Instance", "DBServer")]
    [ValidateNotNullOrEmpty]
    public SqlServerConnectionSettings[] Server { get; set; } = Array.Empty<SqlServerConnectionSettings>();

    /// <summary>Exact names of the jobs to start.</summary>
    [Parameter(Mandatory = true, Position = 1, ValueFromPipelineByPropertyName = true)]
    [Alias("Job")]
    [ValidateNotNullOrEmpty]
    public string[] Name { get; set; } = Array.Empty<string>();

    /// <summary>Step to start at instead of the job's start step.</summary>
    [Parameter]
    [ValidateNotNullOrEmpty]
    public string? StepName { get; set; }

    /// <summary>Waits for each job to finish before starting the next one, and returns its outcome.</summary>
    [Parameter]
    public SwitchParameter Wait { get; set; }

    /// <inheritdoc />
    protected override async Task ProcessRecordAsync()
    {
        var errorAction = this.ResolveErrorAction();
        await ForEachServerAsync(Server, null, "StartDbaXAgentJob", async (client, connection, connectionString) =>
        {
            foreach (var job in Name)
            {
                var target = $"{connection}: {job}";
                if (!ShouldProcess(target, StepName is null ? "Start SQL Server Agent job" : $"Start SQL Server Agent job at step '{StepName}'"))
                {
                    continue;
                }

                try
                {
                    if (Wait.IsPresent)
                    {
                        WriteVerbose($"Waiting for '{job}' on {connection} to finish.");
                    }

                    var run = await client.StartSqlServerAgentJobAsync(connectionString, job, StepName, Wait.IsPresent,
                        cancellationToken: CancelToken).ConfigureAwait(false);
                    WriteLabeled(connection, run);
                }
                catch (Exception ex) when (errorAction != ActionPreference.Stop
                    && ex is not PipelineStoppedException
                    && !(ex is OperationCanceledException && CancelToken.IsCancellationRequested))
                {
                    PowerShellHelpers.ReportExecutionError(this, ex, errorAction, "StartDbaXAgentJob", target);
                }
            }
        }).ConfigureAwait(false);
    }
}
