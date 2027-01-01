using System.Data;
using System.Collections;
using System.Collections.ObjectModel;
using System.Management.Automation;
using System.Management.Automation.Runspaces;
using DBAClientX;
using DBAClientX.PowerShell;
using Microsoft.Data.SqlClient;

namespace DbaClientX.Tests;

[Collection(CmdletFactoryCollection.Name)]
public class InvokeDbaXQueryCmdletTests
{
    [Theory]
    [InlineData(false, ReturnType.PSObject, ActionPreference.Continue, -2146893019, true, "issuing authority is not trusted")]
    [InlineData(true, ReturnType.PSObject, ActionPreference.Continue, -2146893019, true, "issuing authority is not trusted")]
    [InlineData(true, ReturnType.DataRow, ActionPreference.Continue, -2146893019, true, "issuing authority is not trusted")]
    [InlineData(true, ReturnType.PSObject, ActionPreference.Stop, -2146893019, true, "issuing authority is not trusted")]
    [InlineData(true, ReturnType.DataRow, ActionPreference.Stop, -2146893019, true, "issuing authority is not trusted")]
    [InlineData(false, ReturnType.PSObject, ActionPreference.Continue, -2146893019, false, "The TLS handshake failed")]
    [InlineData(false, ReturnType.PSObject, ActionPreference.Continue, 18456, false, "Database login failed")]
    [InlineData(false, ReturnType.PSObject, ActionPreference.Continue, -2, false, "The database operation timed out")]
    [InlineData(false, ReturnType.PSObject, ActionPreference.Continue, 50000, false, "Provider error code: 50000")]
    [InlineData(false, ReturnType.PSObject, ActionPreference.Continue, 102, false, "The database rejected the SQL syntax.")]
    [InlineData(false, ReturnType.PSObject, ActionPreference.Continue, 207, false, "The requested column was not found.")]
    [InlineData(false, ReturnType.PSObject, ActionPreference.Continue, 515, false, "A required column received a NULL value.")]
    [InlineData(false, ReturnType.PSObject, ActionPreference.Continue, 547, false, "The operation violated a database constraint.")]
    [InlineData(false, ReturnType.PSObject, ActionPreference.Continue, 1205, false, "The database detected a deadlock.")]
    [InlineData(false, ReturnType.PSObject, ActionPreference.Continue, 2627, false, "The operation would create a duplicate key.")]
    [InlineData(false, ReturnType.PSObject, ActionPreference.Continue, 8152, false, "A value exceeds the destination field's length limit.")]
    [InlineData(true, ReturnType.PSObject, ActionPreference.Stop, 2628, false, "A value exceeds the destination field's length limit.", "Compare the value length with the destination schema, including whether the limit is measured in bytes or characters.")]
    [InlineData(false, ReturnType.PSObject, ActionPreference.Continue, 137, false, "The SQL Server statement references an undeclared scalar variable.", "Declare the variable in the statement or supply a matching query parameter.")]
    [InlineData(true, ReturnType.PSObject, ActionPreference.Stop, 137, false, "The SQL Server statement references an undeclared scalar variable.", "Declare the variable in the statement or supply a matching query parameter.")]
    [InlineData(false, ReturnType.PSObject, ActionPreference.Stop, -2146893022, true, "The SQL Server target principal name is incorrect.", "Verify that the server name matches the TLS certificate. If using Windows authentication, also verify the SQL Server service principal name (SPN).")]
    public void Query_ReportsSafeProviderDiagnostics(bool stream, ReturnType returnType, ActionPreference errorAction, int number, bool nativeSspi, string expectedMessage, string? expectedAction = null)
    {
        const string querySecret = "statement-secret-value";
        const string providerSecret = "provider-secret-value";
        string query = $"SELECT '{querySecret}'";
        string fingerprint = Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(query))).ToLowerInvariant();
        Exception? inner = nativeSspi
            ? new System.ComponentModel.Win32Exception(number, providerSecret)
            : number == -2146893019
                ? new System.Security.Authentication.AuthenticationException(providerSecret)
                : null;
        var native = ProviderRetryTests.CreateSqlException(providerSecret, inner, (number, 16, 0));
        native.Data["parameter"] = providerSecret;
        CmdletIInvokeDbaXQuery.SqlServerFactory = () => new ProviderFailureSqlServer(native);

        try
        {
            var state = InitialSessionState.CreateDefault();
            state.Commands.Add(new SessionStateCmdletEntry("Invoke-DbaXQuery", typeof(CmdletIInvokeDbaXQuery), null));
            using var powerShell = PowerShell.Create(state);
            powerShell.AddCommand("Invoke-DbaXQuery")
                .AddParameter("Server", "localhost")
                .AddParameter("Database", "master")
                .AddParameter("Query", query)
                .AddParameter("ReturnType", returnType)
                .AddParameter("ErrorAction", errorAction);
            if (stream) powerShell.AddParameter("Stream");

            ErrorRecord record;
            if (errorAction == ActionPreference.Stop)
            {
                record = Assert.ThrowsAny<RuntimeException>(() => powerShell.Invoke()).ErrorRecord;
                Assert.Equal($"{typeof(DbaQueryExecutionException).FullName},{typeof(CmdletIInvokeDbaXQuery).FullName}", record.FullyQualifiedErrorId);
                Assert.Equal(ErrorCategory.NotSpecified, record.CategoryInfo.Category);
                Assert.Null(record.TargetObject);
            }
            else
            {
                Assert.Empty(powerShell.Invoke());
                record = Assert.Single(powerShell.Streams.Error);
                string expectedType = stream ? nameof(SqlException) : nameof(DbaQueryExecutionException);
                Assert.StartsWith($"InvokeDbaXQuery.{expectedType},", record.FullyQualifiedErrorId, StringComparison.Ordinal);
            }

            if (expectedAction != null)
            {
                Assert.Equal(expectedMessage, record.ErrorDetails?.Message);
                Assert.Equal(expectedAction, record.ErrorDetails?.RecommendedAction);
            }

            var displayed = Assert.IsType<ErrorDetails>(record.ErrorDetails);
            Assert.Contains(expectedMessage, displayed.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("Statement fingerprint:", displayed.Message, StringComparison.Ordinal);
            var failure = Assert.IsType<DbaQueryExecutionException>(record.Exception);
            Assert.Equal(number, failure.ProviderErrorCode);
            Assert.Equal(fingerprint, failure.QueryFingerprint);
            Assert.Equal(typeof(SqlException).FullName, failure.ProviderExceptionType);
            Assert.Contains(typeof(SqlException).FullName!, failure.InnerException?.Message, StringComparison.Ordinal);
            Assert.Contains(expectedMessage, failure.Message, StringComparison.Ordinal);
            Assert.Contains($"Statement fingerprint: {fingerprint}", failure.Message, StringComparison.Ordinal);
            Assert.DoesNotContain(providerSecret, record.Exception.ToString(), StringComparison.Ordinal);
            Assert.DoesNotContain(querySecret, record.Exception.ToString(), StringComparison.Ordinal);
        }
        finally
        {
            CmdletIInvokeDbaXQuery.SqlServerFactory = () => new SqlServer();
        }
    }

    private sealed class ProviderFailureSqlServer(SqlException exception) : SqlServer
    {
        protected override Task OpenConnectionAsync(SqlConnection connection, CancellationToken cancellationToken)
            => Task.FromException(exception);
    }

    [Fact]
    public void DataTableReturnType_EmitsSingleDataTable()
    {
        using var table = CreateTable();
        CmdletIInvokeDbaXQuery.SqlServerFactory = () => new DataTableSqlServer(table);

        try
        {
            var results = InvokeQuery(ReturnType.DataTable);

            var result = Assert.Single(results);
            var resultTable = Assert.IsType<DataTable>(result.BaseObject);
            Assert.Equal(2, resultTable.Rows.Count);
        }
        finally
        {
            CmdletIInvokeDbaXQuery.SqlServerFactory = () => new SqlServer();
        }
    }

    [Fact]
    public void DataRowReturnType_EmitsSingleDataRow()
    {
        using var table = CreateTable();
        CmdletIInvokeDbaXQuery.SqlServerFactory = () => new DataTableSqlServer(table);

        try
        {
            var results = InvokeQuery(ReturnType.DataRow);

            var result = Assert.Single(results);
            Assert.IsType<DataRow>(result.BaseObject);
        }
        finally
        {
            CmdletIInvokeDbaXQuery.SqlServerFactory = () => new SqlServer();
        }
    }

    [Theory]
    [InlineData(typeof(CmdletIInvokeDbaXQuery))]
    [InlineData(typeof(CmdletInvokeDbaXMySql))]
    [InlineData(typeof(CmdletInvokeDbaXOracle))]
    [InlineData(typeof(CmdletInvokeDbaXPostgreSql))]
    [InlineData(typeof(CmdletInvokeDbaXSQLite))]
    [InlineData(typeof(CmdletInvokeDbaXQueryStream))]
    [InlineData(typeof(CmdletInvokeDbaXStoredProcedure))]
    public void QueryCmdlets_DefaultToAllRowPowerShellObjects(Type cmdletType)
    {
        var cmdlet = Activator.CreateInstance(cmdletType);
        var returnType = cmdletType.GetProperty("ReturnType")!.GetValue(cmdlet);

        Assert.Equal(ReturnType.PSObject, returnType);
    }

    [Theory]
    [InlineData(null, 37)]
    [InlineData(0, 0)]
    [InlineData(12, 12)]
    public void QueryTimeout_AppliesOnlyWhenExplicitlyBound(int? queryTimeout, int expectedTimeout)
    {
        using var table = CreateTable();
        var sqlServer = new TimeoutCaptureSqlServer(table);
        CmdletIInvokeDbaXQuery.SqlServerFactory = () => sqlServer;

        try
        {
            InvokeQuery(ReturnType.DataTable, queryTimeout);

            Assert.Equal(expectedTimeout, sqlServer.AppliedTimeout);
        }
        finally
        {
            CmdletIInvokeDbaXQuery.SqlServerFactory = () => new SqlServer();
        }
    }

    [Fact]
    public async Task Stop_CancelsTheRunningBufferedQuery()
    {
        var sqlServer = new WaitingSqlServer();
        CmdletIInvokeDbaXQuery.SqlServerFactory = () => sqlServer;
        try
        {
            var state = InitialSessionState.CreateDefault();
            state.Commands.Add(new SessionStateCmdletEntry("Invoke-DbaXQuery", typeof(CmdletIInvokeDbaXQuery), null));
            using var powerShell = PowerShell.Create(state);
            powerShell.AddScript("Invoke-DbaXQuery -Server unreachable.invalid -Database d -Query 'SELECT 1' -ReturnType DataTable");
            var run = Task.Run(() => powerShell.Invoke());
            await sqlServer.Started.Task.WaitAsync(TimeSpan.FromSeconds(30));

            powerShell.Stop();

            await run.WaitAsync(TimeSpan.FromSeconds(30));
            await sqlServer.Cancelled.Task.WaitAsync(TimeSpan.FromSeconds(30));
        }
        finally
        {
            CmdletIInvokeDbaXQuery.SqlServerFactory = () => new SqlServer();
        }
    }

    private sealed class WaitingSqlServer : SqlServer
    {
        internal TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Cancelled { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override async Task<object?> QueryAsync(
            string connectionString,
            string query,
            IDictionary<string, object?>? parameters = null,
            bool useTransaction = false,
            CancellationToken cancellationToken = default,
            IDictionary<string, SqlDbType>? parameterTypes = null,
            IDictionary<string, ParameterDirection>? parameterDirections = null)
        {
            Started.SetResult();
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            }
            catch (OperationCanceledException)
            {
                Cancelled.SetResult();
                throw;
            }

            return null;
        }
    }

    [Fact]
    public void AsDataReader_EmitsSingleLiveReaderWithoutEnumeratingIt()
    {
        using var table = CreateTable();
        var ownedReader = new DbaDataReader(table.CreateDataReader());
        var sqlServer = new DataReaderSqlServer(ownedReader);
        CmdletIInvokeDbaXQuery.SqlServerFactory = () => sqlServer;

        try
        {
            var results = InvokeReader(queryTimeout: 11, parameters: new Hashtable { ["MinimumId"] = 1 });

            var result = Assert.Single(results);
            var reader = Assert.IsType<DbaDataReader>(result.BaseObject);
            Assert.Same(ownedReader, reader);
            Assert.False(reader.IsClosed);
            Assert.True(reader.Read());
            Assert.Equal(1, reader.GetInt32(0));
            Assert.Equal(1, sqlServer.QueryReaderCalls);
            Assert.Equal(11, sqlServer.CommandTimeout);
            Assert.Equal(1, sqlServer.ReceivedParameters!["MinimumId"]);
            Assert.True(sqlServer.ReceivedCancellationToken.CanBeCanceled);
            Assert.True(new SqlConnectionStringBuilder(sqlServer.ReceivedConnectionString).TrustServerCertificate);

            reader.Dispose();
            Assert.True(reader.IsClosed);
        }
        finally
        {
            CmdletIInvokeDbaXQuery.SqlServerFactory = () => new SqlServer();
            ownedReader.Dispose();
        }
    }

    [Fact]
    public void AsDataReader_IsBindableInBufferedQueriesWhileRetainingTheReaderSet()
    {
        var readerParameterSets = typeof(CmdletIInvokeDbaXQuery)
            .GetProperty(nameof(CmdletIInvokeDbaXQuery.AsDataReader))!
            .GetCustomAttributes(typeof(ParameterAttribute), inherit: false)
            .Cast<ParameterAttribute>()
            .Select(attribute => attribute.ParameterSetName)
            .ToArray();
        var streamParameterSets = typeof(CmdletIInvokeDbaXQuery)
            .GetProperty(nameof(CmdletIInvokeDbaXQuery.Stream))!
            .GetCustomAttributes(typeof(ParameterAttribute), inherit: false)
            .Cast<ParameterAttribute>()
            .Select(attribute => attribute.ParameterSetName)
            .ToArray();
        var returnTypeParameterSets = typeof(CmdletIInvokeDbaXQuery)
            .GetProperty(nameof(CmdletIInvokeDbaXQuery.ReturnType))!
            .GetCustomAttributes(typeof(ParameterAttribute), inherit: false)
            .Cast<ParameterAttribute>()
            .Select(attribute => attribute.ParameterSetName)
            .ToArray();

        Assert.Contains("Query", readerParameterSets);
        Assert.Contains("QueryReader", readerParameterSets);
        Assert.DoesNotContain("QueryReader", streamParameterSets);
        Assert.DoesNotContain("QueryReader", returnTypeParameterSets);
    }

    [Fact]
    public void ExplicitFalseAsDataReader_UsesTheBufferedQueryContract()
    {
        using var table = CreateTable();
        CmdletIInvokeDbaXQuery.SqlServerFactory = () => new DataTableSqlServer(table);

        try
        {
            var state = InitialSessionState.CreateDefault();
            state.Commands.Add(new SessionStateCmdletEntry(
                "Invoke-DbaXQuery",
                typeof(CmdletIInvokeDbaXQuery),
                helpFileName: null));

            using var powerShell = PowerShell.Create(state);
            powerShell
                .AddCommand("Invoke-DbaXQuery")
                .AddParameter("Server", "localhost")
                .AddParameter("Database", "tempdb")
                .AddParameter("Query", "SELECT 1")
                .AddParameter("ReturnType", ReturnType.DataTable)
                .AddParameter("Stream", false)
                .AddParameter("AsDataReader", false);

            Collection<PSObject> results = powerShell.Invoke();

            var result = Assert.Single(results);
            Assert.IsType<DataTable>(result.BaseObject);
            Assert.Empty(powerShell.Streams.Warning);
        }
        finally
        {
            CmdletIInvokeDbaXQuery.SqlServerFactory = () => new SqlServer();
        }
    }

    [Fact]
    public void EnabledAsDataReader_RejectsBufferedReturnOptionsBeforeQuerying()
    {
        using var table = CreateTable();
        CmdletIInvokeDbaXQuery.SqlServerFactory = () => new DataTableSqlServer(table);

        try
        {
            var state = InitialSessionState.CreateDefault();
            state.Commands.Add(new SessionStateCmdletEntry(
                "Invoke-DbaXQuery",
                typeof(CmdletIInvokeDbaXQuery),
                helpFileName: null));

            using var powerShell = PowerShell.Create(state);
            powerShell
                .AddCommand("Invoke-DbaXQuery")
                .AddParameter("Server", "localhost")
                .AddParameter("Database", "tempdb")
                .AddParameter("Query", "SELECT 1")
                .AddParameter("ReturnType", ReturnType.DataTable)
                .AddParameter("AsDataReader", true);

            RuntimeException exception = Assert.ThrowsAny<RuntimeException>(() => powerShell.Invoke());

            Assert.Contains("AsDataReader cannot be combined", exception.Message, StringComparison.Ordinal);
        }
        finally
        {
            CmdletIInvokeDbaXQuery.SqlServerFactory = () => new SqlServer();
        }
    }

    [Fact]
    public async Task AsDataReader_DisposesReaderWhenPipelineStopsBeforeDelivery()
    {
        using var table = CreateTable();
        var ownedReader = new DbaDataReader(table.CreateDataReader());
        var sqlServer = new DelayedDataReaderSqlServer(ownedReader);
        CmdletIInvokeDbaXQuery.SqlServerFactory = () => sqlServer;

        try
        {
            using var powerShell = CreateReaderPowerShell(
                queryTimeout: 30,
                parameters: new Hashtable());
            var invocation = powerShell.BeginInvoke();
            Assert.True(
                sqlServer.QueryStarted.Wait(TimeSpan.FromSeconds(5)),
                "The reader query did not start in time.");

            var stopTask = Task.Run(powerShell.Stop);
            Assert.True(
                sqlServer.CancellationRequested.Wait(TimeSpan.FromSeconds(5)),
                "The reader query did not observe pipeline cancellation in time.");
            sqlServer.ReleaseReader();

            await stopTask.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Throws<PipelineStoppedException>(() => powerShell.EndInvoke(invocation));
            Assert.True(
                SpinWait.SpinUntil(() => ownedReader.IsClosed, TimeSpan.FromSeconds(5)),
                "The canceled query reader was not disposed in time.");
        }
        finally
        {
            CmdletIInvokeDbaXQuery.SqlServerFactory = () => new SqlServer();
            sqlServer.QueryStarted.Dispose();
            sqlServer.CancellationRequested.Dispose();
            ownedReader.Dispose();
        }
    }

    private sealed class DataTableSqlServer : SqlServer
    {
        private readonly DataTable _table;

        public DataTableSqlServer(DataTable table)
        {
            _table = table;
        }

        public override Task<object?> QueryAsync(
            string connectionString,
            string query,
            IDictionary<string, object?>? parameters = null,
            bool useTransaction = false,
            CancellationToken cancellationToken = default,
            IDictionary<string, SqlDbType>? parameterTypes = null,
            IDictionary<string, ParameterDirection>? parameterDirections = null)
            => Task.FromResult<object?>(ReturnType == ReturnType.DataRow ? _table.Rows[0] : _table);

        public override Task<DbaDataReader> QueryReaderAsync(
            string connectionString,
            string query,
            IDictionary<string, object?>? parameters = null,
            bool useTransaction = false,
            CancellationToken cancellationToken = default,
            IDictionary<string, SqlDbType>? parameterTypes = null,
            IDictionary<string, ParameterDirection>? parameterDirections = null)
            => throw new InvalidOperationException("The buffered query contract must not request a data reader.");
    }

    private sealed class TimeoutCaptureSqlServer : SqlServer
    {
        private readonly DataTable _table;

        public TimeoutCaptureSqlServer(DataTable table)
        {
            _table = table;
        }

        public int? AppliedTimeout { get; private set; }

        public override Task<object?> QueryAsync(
            string connectionString,
            string query,
            IDictionary<string, object?>? parameters = null,
            bool useTransaction = false,
            CancellationToken cancellationToken = default,
            IDictionary<string, SqlDbType>? parameterTypes = null,
            IDictionary<string, ParameterDirection>? parameterDirections = null)
        {
            using var command = new SqlCommand
            {
                CommandTimeout = 37
            };
            ApplyCommandTimeout(command);
            AppliedTimeout = command.CommandTimeout;
            return Task.FromResult<object?>(_table);
        }
    }

    private sealed class DataReaderSqlServer : SqlServer
    {
        private readonly DbaDataReader _reader;

        public DataReaderSqlServer(DbaDataReader reader)
        {
            _reader = reader;
        }

        public int QueryReaderCalls { get; private set; }

        public string ReceivedConnectionString { get; private set; } = string.Empty;

        public IDictionary<string, object?>? ReceivedParameters { get; private set; }

        public CancellationToken ReceivedCancellationToken { get; private set; }

        public override Task<DbaDataReader> QueryReaderAsync(
            string connectionString,
            string query,
            IDictionary<string, object?>? parameters = null,
            bool useTransaction = false,
            CancellationToken cancellationToken = default,
            IDictionary<string, SqlDbType>? parameterTypes = null,
            IDictionary<string, ParameterDirection>? parameterDirections = null)
        {
            QueryReaderCalls++;
            ReceivedConnectionString = connectionString;
            ReceivedParameters = parameters;
            ReceivedCancellationToken = cancellationToken;
            return Task.FromResult(_reader);
        }
    }

    private sealed class DelayedDataReaderSqlServer : SqlServer
    {
        private readonly DbaDataReader _reader;
        private readonly TaskCompletionSource _releaseReader =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public DelayedDataReaderSqlServer(DbaDataReader reader)
        {
            _reader = reader;
        }

        public ManualResetEventSlim QueryStarted { get; } = new();

        public ManualResetEventSlim CancellationRequested { get; } = new();

        public void ReleaseReader()
            => _releaseReader.TrySetResult();

        public override async Task<DbaDataReader> QueryReaderAsync(
            string connectionString,
            string query,
            IDictionary<string, object?>? parameters = null,
            bool useTransaction = false,
            CancellationToken cancellationToken = default,
            IDictionary<string, SqlDbType>? parameterTypes = null,
            IDictionary<string, ParameterDirection>? parameterDirections = null)
        {
            QueryStarted.Set();
            using var cancellationRegistration = cancellationToken.Register(CancellationRequested.Set);
            await _releaseReader.Task.ConfigureAwait(false);
            return _reader;
        }
    }

    private static DataTable CreateTable()
    {
        var table = new DataTable("Rows");
        table.Columns.Add("Id", typeof(int));
        table.Rows.Add(1);
        table.Rows.Add(2);
        return table;
    }

    [Fact]
    public void WhatIf_ScriptWithSeveralBatchesDoesNotConnect()
    {
        var sqlServer = new SessionCountingSqlServer();
        CmdletIInvokeDbaXQuery.SqlServerFactory = () => sqlServer;

        try
        {
            var state = InitialSessionState.CreateDefault();
            state.Commands.Add(new SessionStateCmdletEntry("Invoke-DbaXQuery", typeof(CmdletIInvokeDbaXQuery), helpFileName: null));
            using var powerShell = PowerShell.Create(state);
            powerShell.AddCommand("Invoke-DbaXQuery").AddParameter("Server", "localhost").AddParameter("Database", "tempdb")
                .AddParameter("Query", "SELECT 1\nGO\nSELECT 2").AddParameter("WhatIf");

            Assert.Empty(powerShell.Invoke());
            Assert.Empty(powerShell.Streams.Error);
            Assert.Equal(0, sqlServer.SessionsStarted);
        }
        finally
        {
            CmdletIInvokeDbaXQuery.SqlServerFactory = () => new SqlServer();
        }
    }

    [Fact]
    public void AppendServerInstance_IsRejectedWithAsDataReader()
    {
        var state = InitialSessionState.CreateDefault();
        state.Commands.Add(new SessionStateCmdletEntry("Invoke-DbaXQuery", typeof(CmdletIInvokeDbaXQuery), helpFileName: null));
        using var powerShell = PowerShell.Create(state);
        powerShell.AddCommand("Invoke-DbaXQuery").AddParameter("Server", "localhost").AddParameter("Database", "tempdb")
            .AddParameter("Query", "SELECT 1").AddParameter("AsDataReader").AddParameter("AppendServerInstance");

        var error = Assert.ThrowsAny<RuntimeException>(() => powerShell.Invoke());
        Assert.Contains("AsDataReader", error.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(false, 0)]
    [InlineData(true, 2)]
    public void Confirm_ScriptIsApprovedOrDeclinedAsAWhole(bool approve, int expectedBatches)
    {
        var sqlServer = new SessionCountingSqlServer();
        CmdletIInvokeDbaXQuery.SqlServerFactory = () => sqlServer;

        try
        {
            var state = InitialSessionState.CreateDefault();
            state.Commands.Add(new SessionStateCmdletEntry("Invoke-DbaXQuery", typeof(CmdletIInvokeDbaXQuery), helpFileName: null));
            var host = new AnsweringHost(approve);
            using var runspace = RunspaceFactory.CreateRunspace(host, state);
            runspace.Open();
            using var powerShell = PowerShell.Create();
            powerShell.Runspace = runspace;
            powerShell.AddCommand("Invoke-DbaXQuery").AddParameter("Server", "localhost").AddParameter("Database", "tempdb")
                .AddParameter("Query", "USE Reporting\nGO\nSELECT 1").AddParameter("ReturnType", ReturnType.DataTable)
                .AddParameter("Confirm", true);

            powerShell.Invoke();

            Assert.Equal(1, host.Prompts);
            Assert.Equal(expectedBatches, sqlServer.Batches.Count);
            Assert.Equal(approve ? 1 : 0, sqlServer.SessionsStarted);
        }
        finally
        {
            CmdletIInvokeDbaXQuery.SqlServerFactory = () => new SqlServer();
        }
    }

    private sealed class SessionCountingSqlServer : SqlServer
    {
        internal int SessionsStarted { get; private set; }
        internal List<string> Batches { get; } = new();

        public override void BeginSession(string connectionString) => SessionsStarted++;

        public override Task BeginSessionAsync(string connectionString, CancellationToken cancellationToken = default)
        {
            SessionsStarted++;
            return Task.CompletedTask;
        }

        public override Task<object?> QueryAsync(
            string connectionString,
            string query,
            IDictionary<string, object?>? parameters = null,
            bool useTransaction = false,
            CancellationToken cancellationToken = default,
            IDictionary<string, SqlDbType>? parameterTypes = null,
            IDictionary<string, ParameterDirection>? parameterDirections = null)
        {
            Batches.Add(query);
            return Task.FromResult<object?>(null);
        }

        protected override void Dispose(bool disposing)
        {
            // The cmdlet disposes the session client after each server; the test reads it afterwards.
        }
    }

    /// <summary>Answers every confirmation prompt with Yes or No and counts the prompts.</summary>
    private sealed class AnsweringHost(bool approve) : System.Management.Automation.Host.PSHost
    {
        private readonly AnsweringUI _ui = new(approve);
        internal int Prompts => _ui.Prompts;
        public override Guid InstanceId { get; } = Guid.NewGuid();
        public override string Name => "ConfirmTest";
        public override Version Version => new(1, 0);
        public override System.Globalization.CultureInfo CurrentCulture => System.Globalization.CultureInfo.InvariantCulture;
        public override System.Globalization.CultureInfo CurrentUICulture => System.Globalization.CultureInfo.InvariantCulture;
        public override System.Management.Automation.Host.PSHostUserInterface UI => _ui;
        public override void EnterNestedPrompt() { }
        public override void ExitNestedPrompt() { }
        public override void NotifyBeginApplication() { }
        public override void NotifyEndApplication() { }
        public override void SetShouldExit(int exitCode) { }
    }

    private sealed class AnsweringUI(bool approve) : System.Management.Automation.Host.PSHostUserInterface
    {
        internal int Prompts { get; private set; }
        public override System.Management.Automation.Host.PSHostRawUserInterface RawUI => null!;
        public override int PromptForChoice(string caption, string message,
            Collection<System.Management.Automation.Host.ChoiceDescription> choices, int defaultChoice)
        {
            Prompts++;
            string answer = approve ? "Yes" : "No";
            return choices.Select((choice, index) => (choice, index)).First(c => c.choice.Label.Replace("&", "") == answer).index;
        }
        public override string ReadLine() => "";
        public override System.Security.SecureString ReadLineAsSecureString() => new();
        public override void Write(string value) { }
        public override void Write(ConsoleColor foregroundColor, ConsoleColor backgroundColor, string value) { }
        public override void WriteLine(string value) { }
        public override void WriteErrorLine(string value) { }
        public override void WriteDebugLine(string value) { }
        public override void WriteProgress(long sourceId, ProgressRecord record) { }
        public override void WriteVerboseLine(string value) { }
        public override void WriteWarningLine(string value) { }
        public override PSCredential PromptForCredential(string caption, string message, string userName, string targetName) => throw new NotSupportedException();
        public override PSCredential PromptForCredential(string caption, string message, string userName, string targetName,
            PSCredentialTypes allowedCredentialTypes, PSCredentialUIOptions options) => throw new NotSupportedException();
        public override Dictionary<string, PSObject> Prompt(string caption, string message,
            Collection<System.Management.Automation.Host.FieldDescription> descriptions) => throw new NotSupportedException();
    }

    private static Collection<PSObject> InvokeQuery(ReturnType returnType, int? queryTimeout = null)
    {
        var state = InitialSessionState.CreateDefault();
        state.Commands.Add(new SessionStateCmdletEntry("Invoke-DbaXQuery", typeof(CmdletIInvokeDbaXQuery), helpFileName: null));

        using var powerShell = PowerShell.Create(state);
        powerShell
            .AddCommand("Invoke-DbaXQuery")
            .AddParameter("Server", "localhost")
            .AddParameter("Database", "tempdb")
            .AddParameter("Query", "SELECT 1")
            .AddParameter("ReturnType", returnType);

        if (queryTimeout.HasValue)
        {
            powerShell.AddParameter("QueryTimeout", queryTimeout.Value);
        }

        return powerShell.Invoke();
    }

    private static Collection<PSObject> InvokeReader(int queryTimeout, Hashtable parameters)
    {
        using var powerShell = CreateReaderPowerShell(queryTimeout, parameters);

        return powerShell.Invoke();
    }

    private static PowerShell CreateReaderPowerShell(int queryTimeout, Hashtable parameters)
    {
        var state = InitialSessionState.CreateDefault();
        state.Commands.Add(new SessionStateCmdletEntry("Invoke-DbaXQuery", typeof(CmdletIInvokeDbaXQuery), helpFileName: null));

        var powerShell = PowerShell.Create(state);
        powerShell
            .AddCommand("Invoke-DbaXQuery")
            .AddParameter("Server", "localhost")
            .AddParameter("Database", "tempdb")
            .AddParameter("Query", "SELECT Id FROM dbo.Rows WHERE Id >= @MinimumId")
            .AddParameter("QueryTimeout", queryTimeout)
            .AddParameter("Parameters", parameters)
            .AddParameter("TrustServerCertificate")
            .AddParameter("AsDataReader");
        return powerShell;
    }
}
