using DBAClientX;
using MySqlConnector;
using System.Data.Common;
using System.Diagnostics;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using System.Threading;
using System.Data;
using System.Reflection;
using System.Runtime.CompilerServices;
using Xunit;

namespace DbaClientX.Tests;

public class MySqlTests
{
    private static readonly FieldInfo TransactionField = typeof(DBAClientX.MySql).GetField("_transaction", BindingFlags.Instance | BindingFlags.NonPublic)!;
    private static readonly FieldInfo TransactionConnectionField = typeof(DBAClientX.MySql).GetField("_transactionConnection", BindingFlags.Instance | BindingFlags.NonPublic)!;
    private static readonly FieldInfo TransactionConnectionStringField = typeof(DBAClientX.MySql).GetField("_transactionConnectionString", BindingFlags.Instance | BindingFlags.NonPublic)!;

    private sealed class MappingCaptureMySql : DBAClientX.MySql
    {
        public IReadOnlyList<(int SourceOrdinal, string DestinationColumn)> Mappings { get; private set; }
            = Array.Empty<(int SourceOrdinal, string DestinationColumn)>();

        protected override Task WriteToServerAsync(
            MySqlBulkCopy bulkCopy,
            IEnumerable<DataRow> rows,
            int columnCount,
            CancellationToken cancellationToken)
        {
            Mappings = bulkCopy.ColumnMappings
                .Select(static mapping => (mapping.SourceOrdinal, mapping.DestinationColumn))
                .ToArray();
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task WriteTableCopyRowsAsync_ConfiguresNameBasedMappingsForCheckpointedBatches()
    {
        using var table = new DataTable();
        table.Columns.Add("SourceId", typeof(long));
        table.Columns.Add("Payload", typeof(string));
        table.Rows.Add(42L, "mapped");
        using var connection = new MySqlConnection();
        using var mySql = new MappingCaptureMySql();

        await mySql.WriteTableCopyRowsAsync(
            connection,
            transaction: null!,
            table,
            "destination_rows",
            batchSize: 1,
            bulkCopyTimeout: 17,
            CancellationToken.None);

        Assert.Equal(
            new[] { (0, "SourceId"), (1, "Payload") },
            mySql.Mappings);
    }

    [Fact]
    public async Task QueryAsync_InvalidServer_ThrowsDbaQueryExecutionException()
    {
        using var mySql = new DBAClientX.MySql();
        var ex = await Assert.ThrowsAsync<DBAClientX.DbaQueryExecutionException>(async () =>
        {
            await mySql.QueryAsync("invalid", "mysql", "user", "pass", "SELECT 1");
        });
        Assert.DoesNotContain("SELECT 1", ex.Message);
        Assert.NotNull(ex.QueryFingerprint);
        Assert.Equal(64, ex.QueryFingerprint!.Length);
    }

    private class PingMySql : DBAClientX.MySql
    {
        public bool ShouldFail { get; set; }

        public override object? ExecuteScalar(string host, string database, string username, string password, string query, IDictionary<string, object?>? parameters = null, bool useTransaction = false, IDictionary<string, MySqlDbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
        {
            if (ShouldFail) throw new DBAClientX.DbaQueryExecutionException("fail", query, new Exception());
            return 1;
        }

        public override Task<object?> ExecuteScalarAsync(string host, string database, string username, string password, string query, IDictionary<string, object?>? parameters = null, bool useTransaction = false, CancellationToken cancellationToken = default, IDictionary<string, MySqlDbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
        {
            if (ShouldFail) throw new DBAClientX.DbaQueryExecutionException("fail", query, new Exception());
            return Task.FromResult<object?>(1);
        }
    }

    [Fact]
    public void Ping_ReturnsTrue_OnSuccess()
    {
        using var mySql = new PingMySql { ShouldFail = false };
        Assert.True(mySql.Ping("h", "d", "u", "p"));
    }

    [Fact]
    public void Ping_ReturnsFalse_OnFailure()
    {
        using var mySql = new PingMySql { ShouldFail = true };
        Assert.False(mySql.Ping("h", "d", "u", "p"));
    }

    [Fact]
    public async Task PingAsync_ReturnsTrue_OnSuccess()
    {
        using var mySql = new PingMySql { ShouldFail = false };
        Assert.True(await mySql.PingAsync("h", "d", "u", "p"));
    }

    [Fact]
    public async Task PingAsync_ReturnsFalse_OnFailure()
    {
        using var mySql = new PingMySql { ShouldFail = true };
        Assert.False(await mySql.PingAsync("h", "d", "u", "p"));
    }

    private class DelayMySql : DBAClientX.MySql
    {
        private readonly TimeSpan _delay;
        private int _current;
        public int MaxConcurrency { get; private set; }

        public DelayMySql(TimeSpan delay)
        {
            _delay = delay;
        }

        public override async Task<object?> QueryAsync(string host, string database, string username, string password, string query, IDictionary<string, object?>? parameters = null, bool useTransaction = false, CancellationToken cancellationToken = default, IDictionary<string, MySqlDbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
        {
            var running = Interlocked.Increment(ref _current);
            try
            {
                MaxConcurrency = Math.Max(MaxConcurrency, running);
                await Task.Delay(_delay, cancellationToken);
                return null;
            }
            finally
            {
                Interlocked.Decrement(ref _current);
            }
        }
    }

    [Fact]
    public async Task RunQueriesInParallel_ExecutesConcurrently()
    {
        var queries = Enumerable.Repeat("SELECT 1", 3).ToArray();
        using var mySql = new DelayMySql(TimeSpan.FromMilliseconds(200));

        var sequential = Stopwatch.StartNew();
        foreach (var query in queries)
        {
            await mySql.QueryAsync("h", "d", "u", "p", query);
        }
        sequential.Stop();

        var parallel = Stopwatch.StartNew();
        await mySql.RunQueriesInParallel(queries, "h", "d", "u", "p");
        parallel.Stop();

        Assert.True(parallel.Elapsed < sequential.Elapsed);
    }

    [Fact]
    public async Task RunQueriesInParallel_RespectsMaxDegreeOfParallelism()
    {
        var queries = Enumerable.Repeat("SELECT 1", 3).ToArray();
        using var mySql = new DelayMySql(TimeSpan.FromMilliseconds(200));

        await mySql.RunQueriesInParallel(queries, "h", "d", "u", "p", maxDegreeOfParallelism: 1);

        Assert.Equal(1, mySql.MaxConcurrency);
    }

    [Fact]
    public async Task RunQueriesInParallel_UsesDefaultThrottling()
    {
        var queries = Enumerable.Repeat("SELECT 1", DBAClientX.MySql.DefaultMaxParallelQueries * 4).ToArray();
        using var mySql = new DelayMySql(TimeSpan.FromMilliseconds(100));

        await mySql.RunQueriesInParallel(queries, "h", "d", "u", "p");

        Assert.InRange(mySql.MaxConcurrency, 1, DBAClientX.MySql.DefaultMaxParallelQueries);
    }

    [Fact]
    public async Task QueryAsync_CanBeCancelled()
    {
        using var mySql = new DelayMySql(TimeSpan.FromSeconds(5));
        using var cts = new CancellationTokenSource(100);
        await Assert.ThrowsAsync<TaskCanceledException>(async () =>
        {
            await mySql.QueryAsync("h", "d", "u", "p", "q", cancellationToken: cts.Token);
        });
    }

    [Fact]
    public async Task RunQueriesInParallel_ForwardsCancellation()
    {
        using var mySql = new DelayMySql(TimeSpan.FromSeconds(5));
        var queries = new[] { "q1", "q2" };
        using var cts = new CancellationTokenSource(100);
        await Assert.ThrowsAsync<TaskCanceledException>(async () =>
        {
            await mySql.RunQueriesInParallel(queries, "h", "d", "u", "p", cts.Token);
        });
    }

    [Fact]
    public async Task RunQueriesInParallel_WithBlankQuery_ThrowsBeforeStartingWork()
    {
        using var mySql = new DelayMySql(TimeSpan.FromSeconds(5));

        var exception = await Assert.ThrowsAsync<ArgumentException>(() =>
            mySql.RunQueriesInParallel(new[] { "SELECT 1", " " }, "h", "d", "u", "p"));

        Assert.Equal("queries", exception.ParamName);
        Assert.Equal(0, mySql.MaxConcurrency);
    }

    private class OpenFailureMySql : DBAClientX.MySql
    {
        public int SyncDisposeCalls { get; private set; }
        public int AsyncDisposeCalls { get; private set; }

        protected override void OpenConnection(MySqlConnection connection)
            => throw new InvalidOperationException("boom");

        protected override Task OpenConnectionAsync(MySqlConnection connection, CancellationToken cancellationToken)
            => Task.FromException(new InvalidOperationException("boom"));

        protected override void DisposeConnection(MySqlConnection connection)
            => SyncDisposeCalls++;

        protected override ValueTask DisposeConnectionAsync(MySqlConnection connection)
        {
            AsyncDisposeCalls++;
            return default;
        }
    }

    [Fact]
    public void ExecuteNonQuery_WhenOpenFails_DisposesConnection()
    {
        using var mySql = new OpenFailureMySql();

        var ex = Assert.Throws<DBAClientX.DbaQueryExecutionException>(() => mySql.ExecuteNonQuery("h", "d", "u", "p", "UPDATE t SET c = 1"));

        Assert.IsType<InvalidOperationException>(ex.InnerException);
        Assert.Equal(1, mySql.SyncDisposeCalls);
        Assert.Equal(0, mySql.AsyncDisposeCalls);
    }

    [Fact]
    public async Task ExecuteNonQueryAsync_WhenOpenFails_DisposesConnection()
    {
        using var mySql = new OpenFailureMySql();

        var ex = await Assert.ThrowsAsync<DBAClientX.DbaQueryExecutionException>(() => mySql.ExecuteNonQueryAsync("h", "d", "u", "p", "UPDATE t SET c = 1"));

        Assert.IsType<InvalidOperationException>(ex.InnerException);
        Assert.Equal(0, mySql.SyncDisposeCalls);
        Assert.Equal(1, mySql.AsyncDisposeCalls);
    }

    [Fact]
    public async Task QueryAsync_WhenOpenFails_DisposesConnectionAsynchronously()
    {
        using var mySql = new OpenFailureMySql();

        var ex = await Assert.ThrowsAsync<DBAClientX.DbaQueryExecutionException>(() => mySql.QueryAsync("h", "d", "u", "p", "SELECT 1"));

        Assert.IsType<InvalidOperationException>(ex.InnerException);
        Assert.Equal(0, mySql.SyncDisposeCalls);
        Assert.Equal(1, mySql.AsyncDisposeCalls);
    }

    [Fact]
    public async Task ExecuteScalarAsync_WhenOpenFails_DisposesConnectionAsynchronously()
    {
        using var mySql = new OpenFailureMySql();

        var ex = await Assert.ThrowsAsync<DBAClientX.DbaQueryExecutionException>(() => mySql.ExecuteScalarAsync("h", "d", "u", "p", "SELECT 1"));

        Assert.IsType<InvalidOperationException>(ex.InnerException);
        Assert.Equal(0, mySql.SyncDisposeCalls);
        Assert.Equal(1, mySql.AsyncDisposeCalls);
    }

    [Fact]
    public async Task ExecuteStoredProcedureAsync_WhenOpenFails_DisposesConnectionAsynchronously()
    {
        using var mySql = new OpenFailureMySql();

        var ex = await Assert.ThrowsAsync<DBAClientX.DbaQueryExecutionException>(() => mySql.ExecuteStoredProcedureAsync("h", "d", "u", "p", "sp_test", parameters: (IDictionary<string, object?>?)null));

        Assert.IsType<InvalidOperationException>(ex.InnerException);
        Assert.Equal(0, mySql.SyncDisposeCalls);
        Assert.Equal(1, mySql.AsyncDisposeCalls);
    }

    private class SeededTransactionMySql : DBAClientX.MySql
    {
        public void SeedActiveTransaction(string connectionString)
        {
            TransactionField.SetValue(this, RuntimeHelpers.GetUninitializedObject(typeof(MySqlTransaction)));
            TransactionConnectionField.SetValue(this, RuntimeHelpers.GetUninitializedObject(typeof(MySqlConnection)));
            TransactionConnectionStringField.SetValue(this, connectionString);
        }
    }

    [Fact]
    public void ExecuteNonQuery_WithDatabaseNameInOtherCase_DoesNotUseTheTransaction()
    {
        using var mySql = new SeededTransactionMySql();
        mySql.SeedActiveTransaction(DBAClientX.MySql.BuildConnectionString("h", "Sales", "u", "p"));

        var ex = Assert.Throws<DBAClientX.DbaQueryExecutionException>(() => mySql.ExecuteNonQuery("h", "sales", "u", "p", "UPDATE t SET c = 1", useTransaction: true));

        Assert.IsType<DBAClientX.DbaTransactionException>(ex.InnerException);
    }

    [Fact]
    public void ExecuteNonQuery_WithMismatchedTransactionConnection_Throws()
    {
        using var mySql = new SeededTransactionMySql();
        mySql.SeedActiveTransaction(DBAClientX.MySql.BuildConnectionString("h1", "d1", "u1", "p1"));

        var ex = Assert.Throws<DBAClientX.DbaQueryExecutionException>(() => mySql.ExecuteNonQuery("h2", "d2", "u2", "p2", "UPDATE t SET c = 1", useTransaction: true));

        Assert.IsType<DBAClientX.DbaTransactionException>(ex.InnerException);
    }

    private class CaptureParametersMySql : DBAClientX.MySql
    {
        public List<(string Name, object? Value, MySqlDbType Type)> Captured { get; } = new();

        protected override void AddParameters(DbCommand command, IDictionary<string, object?>? parameters, IDictionary<string, DbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
        {
            base.AddParameters(command, parameters, parameterTypes, parameterDirections);
            foreach (DbParameter p in command.Parameters)
            {
                if (p is MySqlParameter mp)
                {
                    Captured.Add((mp.ParameterName, mp.Value, mp.MySqlDbType));
                }
            }
        }

        public override Task<object?> QueryAsync(string host, string database, string username, string password, string query, IDictionary<string, object?>? parameters = null, bool useTransaction = false, CancellationToken cancellationToken = default, IDictionary<string, MySqlDbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
        {
            var command = new MySqlCommand(query);
            var dbTypes = ConvertParameterTypes(parameterTypes);
            AddParameters(command, parameters, dbTypes, parameterDirections);
            return Task.FromResult<object?>(null);
        }
    }

    [Fact]
    public async Task QueryAsync_BindsParameters()
    {
        using var mySql = new CaptureParametersMySql();
        var parameters = new Dictionary<string, object?>
        {
            ["@id"] = 5,
            ["@name"] = "test"
        };

        await mySql.QueryAsync("h", "d", "u", "p", "SELECT 1", parameters);

        Assert.Contains(mySql.Captured, p => p.Name == "@id" && p.Value is int v && v == 5);
        Assert.Contains(mySql.Captured, p => p.Name == "@name" && p.Value is string s && s == "test");
    }

    [Fact]
    public async Task QueryAsync_PreservesParameterTypes()
    {
        using var mySql = new CaptureParametersMySql();
        var parameters = new Dictionary<string, object?>
        {
            ["@id"] = 5,
            ["@name"] = "test"
        };
        var types = new Dictionary<string, MySqlDbType>
        {
            ["@id"] = MySqlDbType.Int32,
            ["@name"] = MySqlDbType.VarChar
        };

        await mySql.QueryAsync("h", "d", "u", "p", "SELECT 1", parameters, cancellationToken: CancellationToken.None, parameterTypes: types);

        Assert.Contains(mySql.Captured, p => p.Name == "@id" && p.Type == MySqlDbType.Int32);
        Assert.Contains(mySql.Captured, p => p.Name == "@name" && p.Type == MySqlDbType.VarChar);
    }

    [Fact]
    public async Task QueryAsync_PreservesProviderSpecificParameterTypes()
    {
        using var mySql = new CaptureParametersMySql();
        var parameters = new Dictionary<string, object?>
        {
            ["@json"] = "{\"a\":1}",
            ["@text"] = "body"
        };
        var types = new Dictionary<string, MySqlDbType>
        {
            ["@json"] = MySqlDbType.JSON,
            ["@text"] = MySqlDbType.MediumText
        };

        await mySql.QueryAsync("h", "d", "u", "p", "SELECT 1", parameters, cancellationToken: CancellationToken.None, parameterTypes: types);

        Assert.Contains(mySql.Captured, p => p.Name == "@json" && p.Type == MySqlDbType.JSON);
        Assert.Contains(mySql.Captured, p => p.Name == "@text" && p.Type == MySqlDbType.MediumText);
    }

    private class OutputDictionaryMySql : DBAClientX.MySql
    {
        public override object? Query(string host, string database, string username, string password, string query, IDictionary<string, object?>? parameters = null, bool useTransaction = false, IDictionary<string, MySqlDbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
        {
            using var command = new MySqlCommand();
            var dbTypes = ConvertParameterTypes(parameterTypes);
            AddParameters(command, parameters, dbTypes, parameterDirections);
            foreach (MySqlParameter p in command.Parameters)
            {
                if (p.Direction != ParameterDirection.Input)
                {
                    p.Value = 5;
                }
            }
            UpdateOutputParameters(command, parameters);
            return null;
        }
    }

    [Fact]
    public void Query_UpdatesOutputParameters()
    {
        using var mySql = new OutputDictionaryMySql();
        var parameters = new Dictionary<string, object?> { ["@out"] = null };
        var directions = new Dictionary<string, ParameterDirection> { ["@out"] = ParameterDirection.Output };
        mySql.Query("h", "d", "u", "p", "q", parameters, parameterDirections: directions);
        Assert.Equal(5, parameters["@out"]);
    }

    private class CaptureStoredProcMySql : DBAClientX.MySql
    {
        public List<MySqlParameter> Captured { get; } = new();
        public CommandType CapturedCommandType { get; private set; }

        public override object? ExecuteStoredProcedure(string host, string database, string username, string password, string procedure, IDictionary<string, object?>? parameters = null, bool useTransaction = false, IDictionary<string, MySqlDbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
        {
            using var command = new MySqlCommand(procedure);
            command.CommandType = CommandType.StoredProcedure;
            var dbTypes = ConvertParameterTypes(parameterTypes);
            AddParameters(command, parameters, dbTypes, parameterDirections);
            CapturedCommandType = command.CommandType;
            foreach (MySqlParameter p in command.Parameters)
            {
                Captured.Add(p);
            }
            return null;
        }

        public override Task<object?> ExecuteStoredProcedureAsync(string host, string database, string username, string password, string procedure, IDictionary<string, object?>? parameters = null, bool useTransaction = false, CancellationToken cancellationToken = default, IDictionary<string, MySqlDbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
        {
            ExecuteStoredProcedure(host, database, username, password, procedure, parameters, useTransaction, parameterTypes, parameterDirections);
            return Task.FromResult<object?>(null);
        }
    }

    [Fact]
    public void ExecuteStoredProcedure_BindsParameters()
    {
        using var mySql = new CaptureStoredProcMySql();
        var parameters = new Dictionary<string, object?>
        {
            ["@id"] = 1,
            ["@name"] = "n"
        };
        mySql.ExecuteStoredProcedure("h", "d", "u", "p", "sp_test", parameters);
        Assert.Equal(CommandType.StoredProcedure, mySql.CapturedCommandType);
        Assert.Contains(mySql.Captured, p => p.ParameterName == "@id" && p.Value is int v && v == 1);
        Assert.Contains(mySql.Captured, p => p.ParameterName == "@name" && p.Value is string s && s == "n");
    }

    [Fact]
    public void ExecuteStoredProcedure_NoParameters_AddsNoParameters()
    {
        using var mySql = new CaptureStoredProcMySql();
        mySql.ExecuteStoredProcedure("h", "d", "u", "p", "sp_test", (IDictionary<string, object?>?)null);
        Assert.Equal(CommandType.StoredProcedure, mySql.CapturedCommandType);
        Assert.Empty(mySql.Captured);
    }

    [Fact]
    public async Task ExecuteStoredProcedureAsync_PreservesParameterTypes()
    {
        using var mySql = new CaptureStoredProcMySql();
        var parameters = new Dictionary<string, object?>
        {
            ["@id"] = 5
        };
        var types = new Dictionary<string, MySqlDbType>
        {
            ["@id"] = MySqlDbType.Int32
        };

        await mySql.ExecuteStoredProcedureAsync("h", "d", "u", "p", "sp_test", parameters, parameterTypes: types);

        Assert.Contains(mySql.Captured, p => p.ParameterName == "@id" && p.MySqlDbType == MySqlDbType.Int32);
    }

    [Fact]
    public async Task ExecuteStoredProcedureAsync_PreservesProviderSpecificParameterTypes()
    {
        using var mySql = new CaptureStoredProcMySql();
        var parameters = new Dictionary<string, object?>
        {
            ["@json"] = "{\"a\":1}"
        };
        var types = new Dictionary<string, MySqlDbType>
        {
            ["@json"] = MySqlDbType.JSON
        };

        await mySql.ExecuteStoredProcedureAsync("h", "d", "u", "p", "sp_test", parameters, parameterTypes: types);

        Assert.Contains(mySql.Captured, p => p.ParameterName == "@json" && p.MySqlDbType == MySqlDbType.JSON);
    }

    private class OutputStoredProcMySql : DBAClientX.MySql
    {
        public override object? ExecuteStoredProcedure(string host, string database, string username, string password, string procedure, IEnumerable<DbParameter>? parameters = null, bool useTransaction = false)
        {
            using var command = new MySqlCommand();
            AddParameters(command, parameters);
            foreach (MySqlParameter p in command.Parameters)
            {
                if (p.Direction != ParameterDirection.Input)
                {
                    p.Value = 5;
                }
            }
            return null;
        }

        public override Task<object?> ExecuteStoredProcedureAsync(string host, string database, string username, string password, string procedure, IEnumerable<DbParameter>? parameters = null, bool useTransaction = false, CancellationToken cancellationToken = default)
        {
            ExecuteStoredProcedure(host, database, username, password, procedure, parameters, useTransaction);
            return Task.FromResult<object?>(null);
        }
    }

    [Fact]
    public void ExecuteStoredProcedure_PopulatesOutputParameter()
    {
        using var mySql = new OutputStoredProcMySql();
        var outParam = new MySqlParameter("@out", MySqlDbType.Int32) { Direction = ParameterDirection.Output };
        mySql.ExecuteStoredProcedure("h", "d", "u", "p", "sp_test", new[] { outParam });
        Assert.Equal(5, outParam.Value);
    }

    [Fact]
    public async Task ExecuteStoredProcedureAsync_PopulatesOutputParameter()
    {
        using var mySql = new OutputStoredProcMySql();
        var outParam = new MySqlParameter("@out", MySqlDbType.Int32) { Direction = ParameterDirection.Output };
        await mySql.ExecuteStoredProcedureAsync("h", "d", "u", "p", "sp_test", new[] { outParam });
        Assert.Equal(5, outParam.Value);
    }

    [Fact]
    public void Query_WithEmptySql_Throws()
    {
        using var mySql = new DBAClientX.MySql();

        Assert.Throws<ArgumentException>(() => mySql.Query("h", "d", "u", "p", " "));
    }

    [Fact]
    public void ExecuteStoredProcedure_WithEmptyProcedure_Throws()
    {
        using var mySql = new DBAClientX.MySql();

        Assert.Throws<ArgumentException>(() => mySql.ExecuteStoredProcedure("h", "d", "u", "p", " ", parameters: (IDictionary<string, object?>?)null));
    }

    private class FakeTransactionMySql : DBAClientX.MySql
    {
        public bool TransactionStarted { get; private set; }

        public override void BeginTransaction(string host, string database, string username, string password)
        {
            TransactionStarted = true;
        }

        public override void Commit()
        {
            if (!TransactionStarted) throw new DBAClientX.DbaTransactionException("No active transaction.");
            TransactionStarted = false;
        }

        public override void Rollback()
        {
            if (!TransactionStarted) throw new DBAClientX.DbaTransactionException("No active transaction.");
            TransactionStarted = false;
        }

        public override object? Query(string host, string database, string username, string password, string query, IDictionary<string, object?>? parameters = null, bool useTransaction = false, IDictionary<string, MySqlDbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
        {
            if (useTransaction && !TransactionStarted) throw new DBAClientX.DbaTransactionException("Transaction has not been started.");
            return null;
        }

        public override Task<object?> QueryAsync(string host, string database, string username, string password, string query, IDictionary<string, object?>? parameters = null, bool useTransaction = false, CancellationToken cancellationToken = default, IDictionary<string, MySqlDbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
        {
            return Task.FromResult<object?>(Query(host, database, username, password, query, parameters, useTransaction, parameterTypes, parameterDirections));
        }
    }

    [Fact]
    public void Query_WithTransactionNotStarted_Throws()
    {
        using var mySql = new FakeTransactionMySql();
        Assert.Throws<DBAClientX.DbaTransactionException>(() => mySql.Query("h", "d", "u", "p", "q", null, true));
    }

    [Fact]
    public void Commit_WithoutTransaction_Throws()
    {
        using var mySql = new DBAClientX.MySql();
        Assert.Throws<DBAClientX.DbaTransactionException>(() => mySql.Commit());
    }

    [Fact]
    public void Rollback_WithoutTransaction_Throws()
    {
        using var mySql = new DBAClientX.MySql();
        Assert.Throws<DBAClientX.DbaTransactionException>(() => mySql.Rollback());
    }

    [Fact]
    public void Commit_EndsTransaction()
    {
        using var mySql = new FakeTransactionMySql();
        mySql.BeginTransaction("h", "d", "u", "p");
        mySql.Commit();
        Assert.Throws<DBAClientX.DbaTransactionException>(() => mySql.Query("h", "d", "u", "p", "q", null, true));
    }

    [Fact]
    public void Rollback_EndsTransaction()
    {
        using var mySql = new FakeTransactionMySql();
        mySql.BeginTransaction("h", "d", "u", "p");
        mySql.Rollback();
        Assert.Throws<DBAClientX.DbaTransactionException>(() => mySql.Query("h", "d", "u", "p", "q", null, true));
    }

    [Fact]
    public void Query_UsesTransaction_WhenStarted()
    {
        using var mySql = new FakeTransactionMySql();
        mySql.BeginTransaction("h", "d", "u", "p");
        var ex = Record.Exception(() => mySql.Query("h", "d", "u", "p", "q", null, true));
        Assert.Null(ex);
    }
}
