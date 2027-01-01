using System.Collections.ObjectModel;
using System.Data;
using System.Management.Automation;
using System.Management.Automation.Runspaces;
using DBAClientX;
using DBAClientX.PowerShell;
using Microsoft.Data.SqlClient;
using MySqlConnector;
using NpgsqlTypes;
using Oracle.ManagedDataAccess.Client;

namespace DbaClientX.Tests;

/// <summary>
/// <c>-Stream -ReturnType DataTable|DataSet</c> must return the same result as the query without <c>-Stream</c>.
/// </summary>
[Collection(CmdletFactoryCollection.Name)]
public class StreamedDataTableCmdletTests
{
    [Fact]
    public void InvokeDbaXQueryStream_ShowsSqliteServerMessageByDefault()
    {
        var state = InitialSessionState.CreateDefault();
        state.Commands.Add(new SessionStateCmdletEntry("Invoke-DbaXQueryStream", typeof(CmdletInvokeDbaXQueryStream), null));
        using var powerShell = PowerShell.Create(state);
        powerShell.AddCommand("Invoke-DbaXQueryStream")
            .AddParameter("Provider", "SQLite")
            .AddParameter("ConnectionString", "Data Source=:memory:")
            .AddParameter("Query", "SELECT * FROM missing_table");

        var error = Assert.ThrowsAny<RuntimeException>(() => powerShell.Invoke()).ErrorRecord;

        Assert.Contains("no such table: missing_table", error.ErrorDetails.Message, StringComparison.Ordinal);
        Assert.Contains("no such table: missing_table", error.Exception.Message, StringComparison.Ordinal);
        Assert.Contains("category: MissingTable", error.Exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void InvokeDbaXQueryStream_RedactionPreferenceReportsSqliteCodeWithoutStatementIdentifiers()
    {
        const string sensitiveName = "private_missing_table";
        string query = $"SELECT * FROM {sensitiveName}";
        string fingerprint = Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(query))).ToLowerInvariant();
        var state = InitialSessionState.CreateDefault();
        state.Variables.Add(new SessionStateVariableEntry("DbaXRedactProviderMessages", true, null));
        state.Commands.Add(new SessionStateCmdletEntry("Invoke-DbaXQueryStream", typeof(CmdletInvokeDbaXQueryStream), null));
        using var powerShell = PowerShell.Create(state);
        powerShell.AddCommand("Invoke-DbaXQueryStream")
            .AddParameter("Provider", "SQLite")
            .AddParameter("ConnectionString", "Data Source=:memory:")
            .AddParameter("Query", query);

        var error = Assert.ThrowsAny<RuntimeException>(() => powerShell.Invoke()).ErrorRecord;

        Assert.Contains("Provider error code: 1", error.Exception.Message, StringComparison.Ordinal);
        Assert.Contains("category: MissingTable", error.Exception.Message, StringComparison.Ordinal);
        Assert.Contains($"Statement fingerprint: {fingerprint}", error.Exception.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(sensitiveName, error.Exception.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain(sensitiveName, error.ErrorDetails?.Message ?? string.Empty, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(ReturnType.DataTable)]
    [InlineData(ReturnType.DataSet)]
    public void InvokeDbaXSQLite_StreamWithMixedTypes_ReturnsEveryRowWithWidestSchema(ReturnType returnType)
    {
        var path = Path.Combine(Path.GetTempPath(), "dbaclientx-stream-table-" + Guid.NewGuid().ToString("N") + ".db");
        try
        {
            using (var sqlite = new DBAClientX.SQLite())
            {
                sqlite.ExecuteNonQuery(path, "CREATE TABLE T (Id INTEGER PRIMARY KEY, Value); INSERT INTO T VALUES (1, NULL), (2, 10), (3, 'text'), (4, 2.5);");
            }

            var table = GetTable(Invoke(
                "Invoke-DbaXSQLite",
                typeof(CmdletInvokeDbaXSQLite),
                returnType,
                ("Database", path),
                ("Query", "SELECT Id, Value FROM T ORDER BY Id")));

            Assert.Equal(new object[] { 1L, 2L, 3L, 4L }, table.Rows.Cast<DataRow>().Select(row => row["Id"]).ToArray());
            Assert.Equal(new object[] { DBNull.Value, 10L, "text", 2.5d }, table.Rows.Cast<DataRow>().Select(row => row["Value"]).ToArray());
            Assert.Equal(typeof(long), table.Columns["Id"]!.DataType);
            Assert.Equal(typeof(object), table.Columns["Value"]!.DataType);
        }
        finally
        {
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
            File.Delete(path);
        }
    }

    [Theory]
    [InlineData(ReturnType.DataTable)]
    [InlineData(ReturnType.DataSet)]
    public void InvokeDbaXSQLite_StreamWithNoRows_KeepsTheColumns(ReturnType returnType)
    {
        Collection<PSObject> results = Invoke(
            "Invoke-DbaXSQLite",
            typeof(CmdletInvokeDbaXSQLite),
            returnType,
            ("Database", ":memory:"),
            ("Query", "SELECT 1 AS Value WHERE 1 = 0"));

        var table = GetTable(results);
        Assert.Equal("Value", Assert.Single(table.Columns.Cast<DataColumn>()).ColumnName);
        Assert.Empty(table.Rows);
    }

    [Theory]
    [InlineData(ReturnType.DataTable)]
    [InlineData(ReturnType.DataSet)]
    public void InvokeDbaXQuery_Stream_PreservesTheRequestedResultShape(ReturnType returnType)
    {
        CmdletIInvokeDbaXQuery.SqlServerFactory = () => new StreamSqlServer();
        try
        {
            var results = Invoke(
                "Invoke-DbaXQuery",
                typeof(CmdletIInvokeDbaXQuery),
                returnType,
                ("Server", "localhost"),
                ("Database", "tempdb"),
                ("Query", "SELECT 1"));
            AssertResultShape(results, returnType);
        }
        finally
        {
            CmdletIInvokeDbaXQuery.SqlServerFactory = () => new DBAClientX.SqlServer();
        }
    }

    [Theory]
    [InlineData(ReturnType.DataTable)]
    [InlineData(ReturnType.DataSet)]
    public void InvokeDbaXMySql_Stream_PreservesTheRequestedResultShape(ReturnType returnType)
    {
        CmdletInvokeDbaXMySql.MySqlFactory = () => new StreamMySql();
        try
        {
            AssertResultShape(InvokeWithCredentials("Invoke-DbaXMySql", typeof(CmdletInvokeDbaXMySql), returnType), returnType);
        }
        finally
        {
            CmdletInvokeDbaXMySql.MySqlFactory = () => new DBAClientX.MySql();
        }
    }

    [Theory]
    [InlineData(ReturnType.DataTable)]
    [InlineData(ReturnType.DataSet)]
    public void InvokeDbaXPostgreSql_Stream_PreservesTheRequestedResultShape(ReturnType returnType)
    {
        CmdletInvokeDbaXPostgreSql.PostgreSqlFactory = () => new StreamPostgreSql();
        try
        {
            AssertResultShape(InvokeWithCredentials("Invoke-DbaXPostgreSql", typeof(CmdletInvokeDbaXPostgreSql), returnType), returnType);
        }
        finally
        {
            CmdletInvokeDbaXPostgreSql.PostgreSqlFactory = () => new DBAClientX.PostgreSql();
        }
    }

    [Theory]
    [InlineData(ReturnType.DataTable)]
    [InlineData(ReturnType.DataSet)]
    public void InvokeDbaXOracle_Stream_PreservesTheRequestedResultShape(ReturnType returnType)
    {
        CmdletInvokeDbaXOracle.OracleFactory = () => new StreamOracle();
        try
        {
            AssertResultShape(InvokeWithCredentials("Invoke-DbaXOracle", typeof(CmdletInvokeDbaXOracle), returnType), returnType);
        }
        finally
        {
            CmdletInvokeDbaXOracle.OracleFactory = () => new DBAClientX.Oracle();
        }
    }

    private static Collection<PSObject> InvokeWithCredentials(string name, Type cmdletType, ReturnType returnType)
        => Invoke(
            name,
            cmdletType,
            returnType,
            ("Server", "localhost"),
            ("Database", "app"),
            ("Username", "reader"),
            ("Password", "secret"),
            ("Query", "SELECT 1"));

    private static Collection<PSObject> Invoke(string name, Type cmdletType, ReturnType returnType, params (string Name, object Value)[] parameters)
    {
        var state = InitialSessionState.CreateDefault();
        state.Commands.Add(new SessionStateCmdletEntry(name, cmdletType, helpFileName: null));
        using var powerShell = PowerShell.Create(state);
        powerShell.AddCommand(name);
        foreach (var (parameterName, value) in parameters)
        {
            powerShell.AddParameter(parameterName, value);
        }

        powerShell
            .AddParameter("ReturnType", returnType)
            .AddParameter("Stream")
            .AddParameter("ErrorAction", ActionPreference.Stop);

        Collection<PSObject> results = powerShell.Invoke();
        Assert.False(powerShell.HadErrors);
        return results;
    }

    private static DataTable GetTable(Collection<PSObject> results)
    {
        var table = Assert.Single(results).BaseObject switch
        {
            DataTable dataTable => dataTable,
            DataSet set => Assert.Single(set.Tables.Cast<DataTable>()),
            var other => throw new Xunit.Sdk.XunitException($"Unexpected result type '{other.GetType().FullName}'."),
        };
        Assert.Equal("Table0", table.TableName);
        return table;
    }

    private static void AssertResultShape(Collection<PSObject> results, ReturnType returnType)
    {
        if (returnType == ReturnType.DataTable)
        {
            Assert.Equal(10, Assert.Single(GetTable(results).Rows.Cast<DataRow>())["FirstValue"]);
            return;
        }

        var set = Assert.IsType<DataSet>(Assert.Single(results).BaseObject);
        Assert.Collection(
            set.Tables.Cast<DataTable>(),
            first => Assert.Equal(10, Assert.Single(first.Rows.Cast<DataRow>())["FirstValue"]),
            second => Assert.Equal(20, Assert.Single(second.Rows.Cast<DataRow>())["SecondValue"]));
    }

    /// <summary>A buffered query result with two result sets, as a provider client returns it.</summary>
    private static Task<object?> TwoResultSets(ReturnType returnType)
    {
        var set = new DataSet();
        var first = set.Tables.Add("Table0");
        first.Columns.Add("FirstValue", typeof(int));
        first.Rows.Add(10);
        var second = set.Tables.Add("Table1");
        second.Columns.Add("SecondValue", typeof(int));
        second.Rows.Add(20);
        return Task.FromResult<object?>(returnType == ReturnType.DataTable ? first : set);
    }

    /// <summary>What a provider row stream yields for the same query: the rows of the first result set.</summary>
    private static async IAsyncEnumerable<DataRow> StreamFirstResultSet()
    {
        await Task.Yield();
        var table = new DataTable();
        table.Columns.Add("FirstValue", typeof(int));
        yield return table.Rows.Add(10);
    }

    private sealed class StreamSqlServer : DBAClientX.SqlServer
    {
        public override IAsyncEnumerable<DataRow> QueryStreamAsync(string connectionString, string query, IDictionary<string, object?>? parameters = null, bool useTransaction = false, CancellationToken cancellationToken = default, IDictionary<string, SqlDbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
            => StreamFirstResultSet();

        public override Task<object?> QueryAsync(string connectionString, string query, IDictionary<string, object?>? parameters = null, bool useTransaction = false, CancellationToken cancellationToken = default, IDictionary<string, SqlDbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
            => TwoResultSets(ReturnType);
    }

    private sealed class StreamMySql : DBAClientX.MySql
    {
        public override IAsyncEnumerable<DataRow> QueryStreamAsync(string connectionString, string query, IDictionary<string, object?>? parameters = null, bool useTransaction = false, CancellationToken cancellationToken = default, IDictionary<string, MySqlDbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
            => StreamFirstResultSet();

        public override Task<object?> QueryAsync(string connectionString, string query, IDictionary<string, object?>? parameters = null, bool useTransaction = false, CancellationToken cancellationToken = default, IDictionary<string, MySqlDbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
            => TwoResultSets(ReturnType);
    }

    private sealed class StreamPostgreSql : DBAClientX.PostgreSql
    {
        public override IAsyncEnumerable<DataRow> QueryStreamAsync(string connectionString, string query, IDictionary<string, object?>? parameters = null, bool useTransaction = false, CancellationToken cancellationToken = default, IDictionary<string, NpgsqlDbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
            => StreamFirstResultSet();

        public override Task<object?> QueryAsync(string connectionString, string query, IDictionary<string, object?>? parameters = null, bool useTransaction = false, CancellationToken cancellationToken = default, IDictionary<string, NpgsqlDbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
            => TwoResultSets(ReturnType);
    }

    private sealed class StreamOracle : DBAClientX.Oracle
    {
        public override IAsyncEnumerable<DataRow> QueryStreamAsync(string connectionString, string query, IDictionary<string, object?>? parameters = null, bool useTransaction = false, CancellationToken cancellationToken = default, IDictionary<string, OracleDbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
            => StreamFirstResultSet();

        public override Task<object?> QueryAsync(string connectionString, string query, IDictionary<string, object?>? parameters = null, bool useTransaction = false, CancellationToken cancellationToken = default, IDictionary<string, OracleDbType>? parameterTypes = null, IDictionary<string, ParameterDirection>? parameterDirections = null)
            => TwoResultSets(ReturnType);
    }
}
