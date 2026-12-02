using System;
using System.Data;
using System.Threading.Tasks;
using DBAClientX;
using Xunit;

namespace DbaClientX.Tests;

public class SqlServerSessionTests
{
    [Fact]
    public void BeginSession_InvalidConnectionString_DoesNotOpenSession()
    {
        using var sqlServer = new SqlServer();

        Assert.ThrowsAny<ArgumentException>(() => sqlServer.BeginSession(string.Empty));
        Assert.False(sqlServer.IsSessionActive);
    }

    [Fact]
    public async Task Session_LiveSqlServer_KeepsTemporaryTablesBetweenCalls()
    {
        string? connectionString = Environment.GetEnvironmentVariable("DBACLIENTX_SQLSERVER_TEST_CONNECTION");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(connectionString), "Requires isolated SQL Server.");
        using var sqlServer = new SqlServer { ReturnType = ReturnType.DataTable };

        await sqlServer.BeginSessionAsync(connectionString!);
        Assert.True(sqlServer.IsSessionActive);
        Assert.Throws<InvalidOperationException>(() => sqlServer.BeginSession(connectionString!));

        foreach (var batch in SqlServer.SplitBatches("CREATE TABLE #session_probe (id int);\nGO\nINSERT #session_probe VALUES (1);\nGO 2"))
        {
            sqlServer.ExecuteNonQuery(connectionString!, batch);
        }

        var table = (DataTable)sqlServer.Query(connectionString!, "SELECT COUNT(*) AS Total FROM #session_probe;")!;
        Assert.Equal(2, Convert.ToInt32(table.Rows[0]["Total"]));

        await sqlServer.EndSessionAsync();
        Assert.False(sqlServer.IsSessionActive);
        Assert.ThrowsAny<Exception>(() => sqlServer.Query(connectionString!, "SELECT COUNT(*) FROM #session_probe;"));
    }
}
