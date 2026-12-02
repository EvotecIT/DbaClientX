using System.Data.Common;
using Microsoft.Data.SqlClient;

namespace DBAClientX.PowerShell;

/// <summary>Invokes a SQL Server query or stored procedure.</summary>
/// <para>Connects to a SQL Server instance using integrated security or supplied credentials and executes the specified command.</para>
/// <para>Supports streaming results, multiple buffered return formats, and transferring an owned data reader to a consuming API.</para>
/// <list type="alertSet">
/// <item>
/// <term>Note</term>
/// <description>When <c>-ErrorAction Stop</c> is used, execution will terminate on the first error.</description>
/// </item>
/// </list>
/// <example>
/// <summary>Run a query with integrated security.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>$rows = Invoke-DbaXQuery -Server 'localhost' -Database 'master' -TrustServerCertificate -Query @'
/// SELECT
///     name,
///     database_id,
///     create_date
/// FROM sys.databases
/// WHERE database_id &gt; 4
/// ORDER BY name;
/// '@
///
/// $rows | Format-Table name, database_id, create_date</code>
/// <para>Executes a multi-line query against a local SQL Server instance and returns every row as a PowerShell object.</para>
/// </example>
/// <example>
/// <summary>Execute a stored procedure using credentials.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>$credential = Get-Credential 'app_reader'
/// Invoke-DbaXQuery -Server 'sql01' -Database 'app' -StoredProcedure 'dbo.usp_GetActiveUsers' -Credential $credential -ReturnType DataTable</code>
/// <para>Runs the stored procedure and outputs a <see cref="DataTable"/>.</para>
/// </example>
/// <example>
/// <summary>Stream query rows into a file writer.</summary>
/// <prefix>PS&gt; </prefix>
/// <code>$reader = Invoke-DbaXQuery -Server 'sql01' -Database 'app' -Query 'SELECT * FROM dbo.Users' -AsDataReader
/// try {
///     Export-OfficeCsv -InputObject $reader -Path .\Users.csv
/// } finally {
///     $reader.Dispose()
/// }</code>
/// <para>Returns one live <see cref="DbDataReader"/>. The caller must dispose it after the consuming API finishes reading.</para>
/// </example>
/// <seealso href="https://learn.microsoft.com/dotnet/framework/data/adonet/using-sqlclient">Using SqlClient</seealso>
/// <seealso href="https://github.com/EvotecIT/DbaClientX">Project documentation</seealso>
[Cmdlet(VerbsLifecycle.Invoke, "DbaXQuery", DefaultParameterSetName = "Query", SupportsShouldProcess = true)]
[CmdletBinding()]
public sealed class CmdletIInvokeDbaXQuery : AsyncPSCmdlet {
    internal static Func<DBAClientX.SqlServer> SqlServerFactory { get; set; } = () => new DBAClientX.SqlServer();
    internal static ScriptBlock? QueryOverride { get; set; }
    internal static ScriptBlock? QueryStreamOverride { get; set; }
    internal static ScriptBlock? StoredProcedureOverride { get; set; }
    internal static ScriptBlock? StoredProcedureStreamOverride { get; set; }

    /// <summary>
    /// Specifies one or more SQL Server instances. Instance names, and objects with a SqlInstance property such as
    /// dbatools output, can also come from the pipeline.
    /// </summary>
    [Parameter(Mandatory = true, ParameterSetName = "Query", ValueFromPipeline = true, ValueFromPipelineByPropertyName = true)]
    [Parameter(Mandatory = true, ParameterSetName = "File", ValueFromPipeline = true, ValueFromPipelineByPropertyName = true)]
    [Parameter(Mandatory = true, ParameterSetName = "QueryReader", ValueFromPipeline = true, ValueFromPipelineByPropertyName = true)]
    [Parameter(Mandatory = true, ParameterSetName = "StoredProcedure", ValueFromPipeline = true, ValueFromPipelineByPropertyName = true)]
    [Alias("DBServer", "SqlInstance", "Instance")]
    [ValidateNotNullOrEmpty]
    public string[] Server { get; set; } = Array.Empty<string>();

    /// <summary>Defines the database name.</summary>
    [Parameter(Mandatory = true, ParameterSetName = "Query")]
    [Parameter(Mandatory = true, ParameterSetName = "File")]
    [Parameter(Mandatory = true, ParameterSetName = "QueryReader")]
    [Parameter(Mandatory = true, ParameterSetName = "StoredProcedure")]
    [ValidateNotNullOrEmpty]
    public string Database { get; set; } = string.Empty;

    /// <summary>
    /// The SQL to execute. Lines with only GO (optionally followed by a repeat count) separate batches, as in SQL Server
    /// Management Studio. Batches run in order, and a failing batch stops the rest on that server.
    /// </summary>
    [Parameter(Mandatory = true, ParameterSetName = "Query")]
    [Parameter(Mandatory = true, ParameterSetName = "QueryReader")]
    [ValidateNotNullOrEmpty]
    public string Query { get; set; } = string.Empty;

    /// <summary>Name of the stored procedure to run.</summary>
    [Parameter(Mandatory = true, ParameterSetName = "StoredProcedure")]
    [ValidateNotNullOrEmpty]
    public string StoredProcedure { get; set; } = string.Empty;

    /// <summary>Sets the command timeout in seconds. Specify 0 for no timeout.</summary>
    [Parameter(Mandatory = false, ParameterSetName = "Query")]
    [Parameter(Mandatory = false, ParameterSetName = "File")]
    [Parameter(Mandatory = false, ParameterSetName = "QueryReader")]
    [Parameter(Mandatory = false, ParameterSetName = "StoredProcedure")]
    [ValidateRange(0, int.MaxValue)]
    public int QueryTimeout { get; set; }

    /// <summary>Streams results instead of buffering them. On Windows PowerShell 5.1 a -StoredProcedure result is still read in full and a warning says so.</summary>
    [Parameter(Mandatory = false, ParameterSetName = "Query")]
    [Parameter(Mandatory = false, ParameterSetName = "File")]
    [Parameter(Mandatory = false, ParameterSetName = "StoredProcedure")]
    public SwitchParameter Stream { get; set; }

    /// <summary>Selects the type of returned objects. Defaults to PSObject so an ordinary PowerShell query emits every row.</summary>
    [Parameter(Mandatory = false, ParameterSetName = "Query")]
    [Parameter(Mandatory = false, ParameterSetName = "File")]
    [Parameter(Mandatory = false, ParameterSetName = "StoredProcedure")]
    [Alias("As")]
    public ReturnType ReturnType { get; set; } = ReturnType.PSObject;

    /// <summary>
    /// Script files to run, such as .sql files saved from SQL Server Management Studio. Lines with only GO separate
    /// batches, as they do for -Query.
    /// </summary>
    [Parameter(Mandatory = true, ParameterSetName = "File")]
    [Alias("File", "FilePath")]
    [ValidateNotNullOrEmpty]
    public string[] InputFile { get; set; } = Array.Empty<string>();

    /// <summary>
    /// Adds a SqlInstance property naming the server to every row, so results from several servers can be told apart.
    /// </summary>
    [Parameter(Mandatory = false, ParameterSetName = "Query")]
    [Parameter(Mandatory = false, ParameterSetName = "File")]
    [Parameter(Mandatory = false, ParameterSetName = "StoredProcedure")]
    public SwitchParameter AppendServerInstance { get; set; }

    /// <summary>
    /// When enabled, returns one live reader that owns its command and connection until the caller disposes it.
    /// A disabled switch remains compatible with ordinary buffered query options.
    /// </summary>
    [Parameter(Mandatory = false, ParameterSetName = "Query")]
    [Parameter(Mandatory = true, ParameterSetName = "QueryReader")]
    public SwitchParameter AsDataReader { get; set; }

    /// <summary>Provides additional parameters for the query or procedure.</summary>
    [Parameter(Mandatory = false, ParameterSetName = "Query")]
    [Parameter(Mandatory = false, ParameterSetName = "File")]
    [Parameter(Mandatory = false, ParameterSetName = "QueryReader")]
    [Parameter(Mandatory = false, ParameterSetName = "StoredProcedure")]
    public Hashtable? Parameters { get; set; }

    /// <summary>Optional user name for SQL authentication.</summary>
    [Parameter(Mandatory = false, ParameterSetName = "Query")]
    [Parameter(Mandatory = false, ParameterSetName = "File")]
    [Parameter(Mandatory = false, ParameterSetName = "QueryReader")]
    [Parameter(Mandatory = false, ParameterSetName = "StoredProcedure")]
    public string Username { get; set; } = string.Empty;

    /// <summary>Optional password for SQL authentication.</summary>
    [Parameter(Mandatory = false, ParameterSetName = "Query")]
    [Parameter(Mandatory = false, ParameterSetName = "File")]
    [Parameter(Mandatory = false, ParameterSetName = "QueryReader")]
    [Parameter(Mandatory = false, ParameterSetName = "StoredProcedure")]
    public string Password { get; set; } = string.Empty;

    /// <summary>Optional SQL authentication credential.</summary>
    [Parameter(Mandatory = false, ParameterSetName = "Query")]
    [Parameter(Mandatory = false, ParameterSetName = "File")]
    [Parameter(Mandatory = false, ParameterSetName = "QueryReader")]
    [Parameter(Mandatory = false, ParameterSetName = "StoredProcedure")]
    [Alias("SqlCredential")]
    [Credential]
    public PSCredential? Credential { get; set; }

    /// <summary>Trusts the SQL Server TLS certificate without validating the certificate chain.</summary>
    [Parameter(Mandatory = false, ParameterSetName = "Query")]
    [Parameter(Mandatory = false, ParameterSetName = "File")]
    [Parameter(Mandatory = false, ParameterSetName = "QueryReader")]
    [Parameter(Mandatory = false, ParameterSetName = "StoredProcedure")]
    public SwitchParameter TrustServerCertificate { get; set; }

    private ActionPreference ErrorAction;
    private string _currentServer = string.Empty;
    private DBAClientX.SqlServer? _session;
    private bool _wantSession;
    private const string ErrorIdPrefix = "InvokeDbaXQuery";

    /// <summary>
    /// Initializes cmdlet state before pipeline execution begins.
    /// </summary>
    protected override Task BeginProcessingAsync() {
        // Get the error action preference as user requested
        // It first sets the error action to the default error action preference
        // If the user has specified the error action, it will set the error action to the user specified error action
        ErrorAction = this.ResolveErrorAction();

        return Task.CompletedTask;
    }

    /// <summary>
    /// Processes input and performs the cmdlet's primary work.
    /// </summary>
    protected override async Task ProcessRecordAsync() {
        await Task.Yield();
        var returnDataReader = AsDataReader.IsPresent;
        if (returnDataReader &&
            (Stream.IsPresent || MyInvocation.BoundParameters.ContainsKey(nameof(ReturnType)))) {
            throw new ArgumentException(
                "AsDataReader cannot be combined with Stream or ReturnType when enabled.",
                nameof(AsDataReader));
        }
        if (returnDataReader && AppendServerInstance.IsPresent) {
            throw new ArgumentException(
                "AppendServerInstance labels rows, so it cannot be combined with AsDataReader.",
                nameof(AppendServerInstance));
        }
        if (AppendServerInstance.IsPresent && (ReturnType == ReturnType.DataTable || ReturnType == ReturnType.DataSet)) {
            throw new ArgumentException(
                "AppendServerInstance labels rows, so it needs -ReturnType PSObject or DataRow.",
                nameof(AppendServerInstance));
        }

        if (!string.IsNullOrEmpty(StoredProcedure)) {
            foreach (var server in Server) {
                await ExecuteAsync(server, StoredProcedure).ConfigureAwait(false);
            }
            return;
        }

        var batches = ResolveBatches();
        if (returnDataReader && (Server.Length != 1 || batches.Count != 1)) {
            throw new ArgumentException(
                "AsDataReader returns one reader, so it needs one server and a query without GO separators.",
                nameof(AsDataReader));
        }

        foreach (var server in Server) {
            // A script is confirmed as a whole: declining one batch, such as a USE, must not let later batches run
            // somewhere else. -WhatIf and a declined prompt therefore skip the server without connecting.
            var script = batches.Count > 1;
            if (script && !ShouldProcess($"{server}/{Database}", $"Execute SQL Server script ({batches.Count} batches)")) {
                continue;
            }

            _wantSession = script && !HasOverride();
            try {
                foreach (var batch in batches) {
                    if (!await ExecuteAsync(server, batch, confirmed: script).ConfigureAwait(false)) {
                        break;
                    }
                }
            } finally {
                _wantSession = false;
                EndSession();
            }
        }
    }

    /// <summary>Runs one query batch, or the stored procedure, against one server. Returns false when it failed.</summary>
    private async Task<bool> ExecuteAsync(string server, string query, bool confirmed = false) {
        _currentServer = server;
        var returnDataReader = AsDataReader.IsPresent;
        var action = !string.IsNullOrEmpty(StoredProcedure) ? "Execute SQL Server stored procedure" : "Execute SQL Server query";
        if (!confirmed && !ShouldProcess($"{server}/{Database}", action)) {
            return true;
        }
        if (!TryBeginSession(server)) {
            return false;
        }
        try {
            var parameters = PowerShellHelpers.ToDictionaryOrNull(Parameters);

            // Streaming branch using asynchronous enumeration when supported
#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER
            if (Stream.IsPresent)
            {
                if (!string.IsNullOrEmpty(StoredProcedure))
                {
                    if (StoredProcedureStreamOverride is not null)
                    {
                        var overrideParameters = PowerShellHelpers.ToInMemoryDbParameters(parameters);
                        WriteRows(PowerShellHelpers.InvokeDataRowOverride(StoredProcedureStreamOverride, this, parameters, overrideParameters));
                        return true;
                    }
                }

                if (QueryStreamOverride is not null)
                {
                    WriteRows(PowerShellHelpers.InvokeDataRowOverride(QueryStreamOverride, this, parameters, null));
                    return true;
                }
            }
#endif

            object? result;
            if (!string.IsNullOrEmpty(StoredProcedure)) {
                if (StoredProcedureOverride is not null)
                {
                    var overrideParameters = PowerShellHelpers.ToInMemoryDbParameters(parameters);
                    result = await PowerShellHelpers.InvokeOverrideAsync<object?>(StoredProcedureOverride, this, parameters, overrideParameters).ConfigureAwait(false);
                    if (result != null) {
                        if (ReturnType == ReturnType.PSObject) {
                            //var resultConverted = result as DataTable;
                            foreach (DataRow row in ((DataTable)result).Rows) {
                                WriteObject(PSObjectConverter.DataRowToPSObject(row));
                            }
                        } else if (ReturnType == ReturnType.DataRow) {
                            WriteObject(result, true);
                        } else {
                            WriteObject(result);
                        }
                    }
                    return true;
                }
            } else {
                if (QueryOverride is not null)
                {
                    result = await PowerShellHelpers.InvokeOverrideAsync<object?>(QueryOverride, this, parameters, null).ConfigureAwait(false);
                    if (result != null) {
                        if (ReturnType == ReturnType.PSObject) {
                            //var resultConverted = result as DataTable;
                            foreach (DataRow row in ((DataTable)result).Rows) {
                                WriteObject(PSObjectConverter.DataRowToPSObject(row));
                            }
                        } else if (ReturnType == ReturnType.DataRow) {
                            WriteObject(result, true);
                        } else {
                            WriteObject(result);
                        }
                    }
                    return true;
                }
            }

            var connectionString = BuildConnectionString(server);
            if (returnDataReader)
            {
                await WriteDataReaderAsync(connectionString, query, parameters).ConfigureAwait(false);
                return true;
            }

            if (!PowerShellHelpers.TryValidateConnection(this, "sqlserver", connectionString, ErrorAction))
            {
                return true;
            }

#if !(NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER)
            if (Stream.IsPresent)
            {
                if (string.IsNullOrEmpty(StoredProcedure))
                {
                    using var readerSqlServerLease = LeaseSqlServer();
                    var readerSqlServer = readerSqlServerLease.Client;
                    await DbaXReaderStream.WriteAsync(
                        () => readerSqlServer.QueryReaderAsync(connectionString, query, parameters, cancellationToken: CancelToken),
                        ReturnType,
                        WriteObjectAcknowledged,
                        CancelToken).ConfigureAwait(false);
                    return true;
                }

                WriteWarning("Windows PowerShell 5.1 reads stored procedure results in full; PowerShell 7 streams them.");
            }
#endif

            if (ReturnType == ReturnType.PSObject && string.IsNullOrEmpty(StoredProcedure))
            {
                using var psObjectSqlServerLease = LeaseSqlServer();
                var psObjectSqlServer = psObjectSqlServerLease.Client;
                string[] columnNames = Array.Empty<string>();
                object[] values = Array.Empty<object>();
                void Initialize(IDataRecord record)
                {
                    columnNames = PSObjectConverter.GetUniqueColumnNames(record);
                    values = new object[columnNames.Length];
                }

                PSObject Map(IDataRecord record) =>
                    PSObjectConverter.DataRecordToPSObject(record, columnNames, values);

#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER
                if (Stream.IsPresent)
                {
                    await WritePSObjectsAsync(psObjectSqlServer.QueryStreamAsync(
                        connectionString,
                        query,
                        Map,
                        parameters,
                        cancellationToken: CancelToken,
                        initialize: Initialize)).ConfigureAwait(false);
                }
                else
                {
                    var rows = await psObjectSqlServer.QueryAsListAsync(
                        connectionString,
                        query,
                        Map,
                        parameters,
                        cancellationToken: CancelToken,
                        initialize: Initialize).ConfigureAwait(false);
                    foreach (var row in rows)
                    {
                        WriteObject(row);
                    }
                }
#else
                var rows = await psObjectSqlServer.QueryAsListAsync(
                    connectionString,
                    query,
                    Map,
                    parameters,
                    cancellationToken: CancelToken,
                    initialize: Initialize).ConfigureAwait(false);
                foreach (var row in rows)
                {
                    WriteObject(row);
                }
#endif
                return true;
            }

#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER
            if (Stream.IsPresent)
            {
                if (!string.IsNullOrEmpty(StoredProcedure))
                {
                    var dbParameters = PowerShellHelpers.ToDbParameters(parameters, static (name, value) => (DbParameter)new SqlParameter(name, value ?? DBNull.Value));
                    using var sqlServerLease = LeaseSqlServer();
                    var sqlServer = sqlServerLease.Client;
                    await WriteRowsAsync(sqlServer.ExecuteStoredProcedureStreamAsync(connectionString, StoredProcedure, dbParameters, cancellationToken: CancelToken)).ConfigureAwait(false);
                    return true;
                }

                using var streamSqlServerLease = LeaseSqlServer();
                var streamSqlServer = streamSqlServerLease.Client;
                await WriteRowsAsync(streamSqlServer.QueryStreamAsync(connectionString, query, parameters, cancellationToken: CancelToken)).ConfigureAwait(false);
                return true;
            }
#endif

            if (!string.IsNullOrEmpty(StoredProcedure)) {
                var dbParameters = PowerShellHelpers.ToDbParameters(parameters, static (name, value) => (DbParameter)new SqlParameter(name, value ?? DBNull.Value));
                using var sqlServerLease = LeaseSqlServer();
                var sqlServer = sqlServerLease.Client;
                result = sqlServer.ExecuteStoredProcedure(connectionString, StoredProcedure, dbParameters);
            } else {
                using var sqlServerLease = LeaseSqlServer();
                var sqlServer = sqlServerLease.Client;
                result = sqlServer.Query(connectionString, query, parameters);
            }
            if (result != null) {
                if (ReturnType == ReturnType.PSObject) {
                    //var resultConverted = result as DataTable;
                    foreach (DataRow row in ((DataTable)result).Rows) {
                        WriteObject(PSObjectConverter.DataRowToPSObject(row));
                    }
                } else if (ReturnType == ReturnType.DataRow) {
                    WriteObject(result, true);
                } else {
                    WriteObject(result);
                }
            }
        } catch (Exception ex) when (ex is not PipelineStoppedException) {
            PowerShellHelpers.ReportExecutionError(this, ex, ErrorAction, "InvokeDbaXQuery", Database, query);
            return false;
        }

        return true;
    }

    private IReadOnlyList<string> ResolveBatches() {
        if (ParameterSetName != "File") {
            return DBAClientX.SqlServer.SplitBatches(Query);
        }

        var batches = new List<string>();
        foreach (var file in InputFile) {
            var path = SessionState.Path.GetUnresolvedProviderPathFromPSPath(file);
            batches.AddRange(DBAClientX.SqlServer.SplitBatches(File.ReadAllText(path)));
        }

        return batches;
    }

    /// <summary>
    /// Opens one connection per server for a script with several batches, so temporary tables, SET options and USE
    /// carry from one batch to the next as they do in SQL Server Management Studio. The connection opens with the
    /// first approved batch, so -WhatIf never connects. Returns false when it failed.
    /// </summary>
    private bool TryBeginSession(string server) {
        if (!_wantSession || _session is not null) {
            return true;
        }

        var session = CreateSqlServer();
        try {
            session.BeginSession(BuildConnectionString(server));
            _session = session;
            return true;
        } catch (Exception ex) {
            session.Dispose();
            PowerShellHelpers.ReportExecutionError(this, ex, ErrorAction, ErrorIdPrefix, server);
            return false;
        }
    }

    private void EndSession() {
        var session = _session;
        _session = null;
        session?.Dispose();
    }

    private string BuildConnectionString(string server) {
        var (resolvedUsername, resolvedPassword, integratedSecurity) = PowerShellHelpers.ResolveSqlServerCredential(Username, Password, Credential);
        return DBAClientX.SqlServer.BuildConnectionString(
            server,
            Database,
            integratedSecurity,
            resolvedUsername,
            resolvedPassword,
            trustServerCertificate: TrustServerCertificate.IsPresent);
    }

    /// <summary>Uses the open session client, or a new client that the caller disposes.</summary>
    private SqlServerLease LeaseSqlServer()
        => _session is null ? new SqlServerLease(CreateSqlServer(), owned: true) : new SqlServerLease(_session, owned: false);

    private readonly struct SqlServerLease : IDisposable {
        private readonly bool _owned;

        internal SqlServerLease(DBAClientX.SqlServer client, bool owned) {
            Client = client;
            _owned = owned;
        }

        internal DBAClientX.SqlServer Client { get; }

        public void Dispose() {
            if (_owned) {
                Client.Dispose();
            }
        }
    }

    private static bool HasOverride()
        => QueryOverride is not null || QueryStreamOverride is not null || StoredProcedureOverride is not null || StoredProcedureStreamOverride is not null;

    private DBAClientX.SqlServer CreateSqlServer()
    {
        var sqlServer = SqlServerFactory();
        sqlServer.ReturnType = ReturnType;
        PowerShellHelpers.ApplyQueryTimeout(sqlServer, QueryTimeout, MyInvocation.BoundParameters.ContainsKey(nameof(QueryTimeout)));
        return PowerShellHelpers.WriteProviderMessagesToVerbose(sqlServer, WriteVerbose);
    }

    private async Task WriteDataReaderAsync(string connectionString, string query, IDictionary<string, object?>? parameters)
    {
        using var sqlServerLease = LeaseSqlServer();
        var sqlServer = sqlServerLease.Client;
        DbaDataReader? reader = null;
        try
        {
            reader = await sqlServer.QueryReaderAsync(
                connectionString,
                query,
                parameters,
                cancellationToken: CancelToken).ConfigureAwait(false);
            WriteObjectAndWait(reader, enumerateCollection: false);
            reader = null;
        }
        finally
        {
            if (reader != null)
            {
                await reader.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER
    private async Task WritePSObjectsAsync(IAsyncEnumerable<PSObject> rows)
    {
        await foreach (var row in rows.ConfigureAwait(false))
        {
            WriteObject(row);
        }
    }
#endif

    // Every result path writes through these two methods, so -AppendServerInstance labels rows in one place.
    private new void WriteObject(object? sendToPipeline)
        => WriteObject(sendToPipeline, enumerateCollection: false);

    private new void WriteObject(object? sendToPipeline, bool enumerateCollection) {
        if (!AppendServerInstance.IsPresent || sendToPipeline is null) {
            base.WriteObject(sendToPipeline, enumerateCollection);
            return;
        }

        var items = enumerateCollection ? LanguagePrimitives.GetEnumerable(sendToPipeline) : null;
        if (items is null) {
            base.WriteObject(AddServerInstance(sendToPipeline), false);
            return;
        }

        foreach (var item in items) {
            base.WriteObject(AddServerInstance(item), false);
        }
    }

    /// <summary>
    /// Writes one streamed row and waits until the pipeline accepts it, so a slow consumer holds the reader back
    /// instead of rows queueing up in memory.
    /// </summary>
    private void WriteObjectAcknowledged(object? sendToPipeline, bool enumerateCollection) {
        if (AppendServerInstance.IsPresent && sendToPipeline is not null && !enumerateCollection) {
            sendToPipeline = AddServerInstance(sendToPipeline);
        }

        WriteObjectAndWait(sendToPipeline, enumerateCollection);
    }

    private PSObject AddServerInstance(object? item) {
        var row = PSObject.AsPSObject(item);
        row.Properties.Remove("SqlInstance");
        row.Properties.Add(new PSNoteProperty("SqlInstance", _currentServer));
        return row;
    }

    private void WriteRows(IEnumerable<DataRow> rows)
        => DbaXResultWriter.WriteRows(rows, ReturnType, WriteObject);

#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER
    private Task WriteRowsAsync(IAsyncEnumerable<DataRow> rows)
        => DbaXResultWriter.WriteRowsAsync(rows, ReturnType, WriteObject);
#endif
}
