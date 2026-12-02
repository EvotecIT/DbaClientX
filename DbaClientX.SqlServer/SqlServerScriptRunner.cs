using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

namespace DBAClientX;

/// <summary>One batch of a script, handed to the caller to run and present.</summary>
public sealed class SqlServerScriptBatch
{
    internal SqlServerScriptBatch(string server, string text, int number, int count, SqlServer client, bool scriptConfirmed)
    {
        Server = server;
        Text = text;
        Number = number;
        Count = count;
        Client = client;
        ScriptConfirmed = scriptConfirmed;
    }

    /// <summary>Server the batch runs against.</summary>
    public string Server { get; }

    /// <summary>Text of the batch, without its GO separator.</summary>
    public string Text { get; }

    /// <summary>Position of the batch in the script, starting at 1.</summary>
    public int Number { get; }

    /// <summary>Number of batches in the script.</summary>
    public int Count { get; }

    /// <summary>
    /// Client to run the batch on. For a script with several batches it holds the server's session, so every batch
    /// shares one connection. The runner disposes it.
    /// </summary>
    public SqlServer Client { get; }

    /// <summary>
    /// True when the whole script was confirmed before it started. A script with a single batch is left for the
    /// caller to confirm.
    /// </summary>
    public bool ScriptConfirmed { get; }
}

/// <summary>
/// Runs a SQL Server script, split on GO lines, against several servers the way SQL Server Management Studio runs it
/// against one.
/// </summary>
/// <remarks>
/// For each server, a script with several batches is confirmed once before anything connects; a declined script
/// skips that server. Its batches then share one session connection, so temporary tables, SET options and USE carry
/// from one batch to the next. A batch that fails stops the rest of that server's script, and the runner moves on to
/// the next server. The caller runs and presents each batch and reports its failures; the runner reports failures
/// that happen outside a batch, such as a session that cannot open.
/// </remarks>
public sealed class SqlServerScriptRunner
{
    private readonly Func<SqlServer> _createClient;
    private readonly Func<string, string> _connectionString;

    /// <summary>Creates a runner.</summary>
    /// <param name="createClient">Creates a configured client. The runner disposes every client it creates.</param>
    /// <param name="connectionString">Builds the connection string for a server.</param>
    public SqlServerScriptRunner(Func<SqlServer> createClient, Func<string, string> connectionString)
    {
        _createClient = createClient ?? throw new ArgumentNullException(nameof(createClient));
        _connectionString = connectionString ?? throw new ArgumentNullException(nameof(connectionString));
    }

    /// <summary>
    /// Confirms a script with several batches for one server, given the server and the batch count. Return false to
    /// skip the server without connecting. When unset, every script runs.
    /// </summary>
    public Func<string, int, bool>? ConfirmScript { get; set; }

    /// <summary>
    /// Receives a failure outside a batch's own handling, such as a session that cannot open or an exception a batch
    /// let through. The runner then moves on to the next server; throw from here to stop every server. When unset,
    /// the failure propagates.
    /// </summary>
    public Action<string, Exception>? ServerFailed { get; set; }

    /// <summary>
    /// Whether a script with several batches shares one session connection per server. Defaults to true; when false,
    /// every batch gets its own client.
    /// </summary>
    public bool ShareSession { get; set; } = true;

    /// <summary>Reads script files and splits each one into batches on GO lines, in file order.</summary>
    /// <param name="paths">Full paths of the script files.</param>
    public static IReadOnlyList<string> ReadScriptFiles(IEnumerable<string> paths)
    {
        if (paths is null)
        {
            throw new ArgumentNullException(nameof(paths));
        }

        var batches = new List<string>();
        foreach (var path in paths)
        {
            batches.AddRange(SqlServer.SplitBatches(File.ReadAllText(path)));
        }

        return batches;
    }

    /// <summary>Runs the batches on each server in turn.</summary>
    /// <param name="servers">Servers to run the script against.</param>
    /// <param name="batches">Batches of the script.</param>
    /// <param name="runBatch">Runs one batch and returns false when it failed, which stops that server's script.</param>
    public void Run(IEnumerable<string> servers, IReadOnlyList<string> batches, Func<SqlServerScriptBatch, bool> runBatch)
    {
        Validate(servers, batches, runBatch);
        foreach (var server in servers)
        {
            if (!Confirm(server, batches.Count))
            {
                continue;
            }

            SqlServer? session = null;
            try
            {
                session = OpenSession(batches.Count);
                session?.BeginSession(_connectionString(server));
                for (var i = 0; i < batches.Count; i++)
                {
                    var client = session ?? _createClient();
                    try
                    {
                        if (!runBatch(new SqlServerScriptBatch(server, batches[i], i + 1, batches.Count, client, batches.Count > 1)))
                        {
                            break;
                        }
                    }
                    finally
                    {
                        if (session is null)
                        {
                            client.Dispose();
                        }
                    }
                }
            }
            catch (Exception ex) when (ServerFailed is not null)
            {
                ServerFailed(server, ex);
            }
            finally
            {
                session?.Dispose();
            }
        }
    }

    /// <summary>Runs the batches on each server in turn.</summary>
    /// <param name="servers">Servers to run the script against.</param>
    /// <param name="batches">Batches of the script.</param>
    /// <param name="runBatch">Runs one batch and returns false when it failed, which stops that server's script.</param>
    /// <param name="cancellationToken">
    /// Token that stops the run between batches and while a session opens. Cancelling it ends the whole run with
    /// <see cref="OperationCanceledException"/>; it is not reported to <see cref="ServerFailed"/>.
    /// </param>
    public async Task RunAsync(IEnumerable<string> servers, IReadOnlyList<string> batches,
        Func<SqlServerScriptBatch, Task<bool>> runBatch, CancellationToken cancellationToken = default)
    {
        Validate(servers, batches, runBatch);
        foreach (var server in servers)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!Confirm(server, batches.Count))
            {
                continue;
            }

            SqlServer? session = null;
            try
            {
                session = OpenSession(batches.Count);
                if (session is not null)
                {
                    await session.BeginSessionAsync(_connectionString(server), cancellationToken).ConfigureAwait(false);
                }

                for (var i = 0; i < batches.Count; i++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var client = session ?? _createClient();
                    try
                    {
                        if (!await runBatch(new SqlServerScriptBatch(server, batches[i], i + 1, batches.Count, client, batches.Count > 1)).ConfigureAwait(false))
                        {
                            break;
                        }
                    }
                    finally
                    {
                        if (session is null)
                        {
                            client.Dispose();
                        }
                    }
                }
            }
            catch (Exception ex) when (ServerFailed is not null && !IsCancellation(ex, cancellationToken))
            {
                ServerFailed(server, ex);
            }
            finally
            {
                session?.Dispose();
            }
        }
    }

    /// <summary>True when the caller's own token stopped the run, which ends every server rather than one.</summary>
    private static bool IsCancellation(Exception ex, CancellationToken cancellationToken)
        => ex is OperationCanceledException && cancellationToken.IsCancellationRequested;

    private bool Confirm(string server, int batchCount)
        => batchCount < 2 || ConfirmScript is null || ConfirmScript(server, batchCount);

    /// <summary>Creates the client that will hold the session, or null when batches get their own clients.</summary>
    private SqlServer? OpenSession(int batchCount)
        => ShareSession && batchCount > 1 ? _createClient() : null;

    private static void Validate(IEnumerable<string> servers, IReadOnlyList<string> batches, object runBatch)
    {
        if (servers is null)
        {
            throw new ArgumentNullException(nameof(servers));
        }

        if (batches is null)
        {
            throw new ArgumentNullException(nameof(batches));
        }

        if (runBatch is null)
        {
            throw new ArgumentNullException(nameof(runBatch));
        }
    }
}
