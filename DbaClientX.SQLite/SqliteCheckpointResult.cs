namespace DBAClientX;

/// <summary>Reports SQLite's checkpoint status for the current WAL, including partial progress.</summary>
public sealed class SqliteCheckpointResult
{
    internal SqliteCheckpointResult(bool busy, int logFrames, int checkpointedFrames, TimeSpan elapsed)
    {
        Busy = busy;
        LogFrames = logFrames;
        CheckpointedFrames = checkpointedFrames;
        Elapsed = elapsed;
    }

    /// <summary>True when a blocking checkpoint could not complete because of another connection.</summary>
    public bool Busy { get; }

    /// <summary>Number of frames in the WAL, or -1 when no WAL is available.</summary>
    public int LogFrames { get; }

    /// <summary>Number of frames copied to the database, or -1 when no WAL is available.</summary>
    public int CheckpointedFrames { get; }

    /// <summary>Time from the request through receipt of SQLite's result row.</summary>
    public TimeSpan Elapsed { get; }
}
