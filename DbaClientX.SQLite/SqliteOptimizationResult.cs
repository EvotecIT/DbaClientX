namespace DBAClientX;

/// <summary>Outcome of a budgeted SQLite planner optimization.</summary>
public sealed class SqliteOptimizationResult
{
    internal SqliteOptimizationResult(bool budgetExpired, TimeSpan elapsed)
    {
        BudgetExpired = budgetExpired;
        Elapsed = elapsed;
    }

    /// <summary>True when the time budget expired. Caller cancellation throws instead.</summary>
    public bool BudgetExpired { get; }

    /// <summary>Elapsed time including connection setup and cleanup.</summary>
    public TimeSpan Elapsed { get; }
}
