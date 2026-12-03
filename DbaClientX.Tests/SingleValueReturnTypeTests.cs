using System.Data;
using DBAClientX;
using DBAClientX.PowerShell;

namespace DbaClientX.Tests;

public class SingleValueReturnTypeTests
{
    [Theory]
    [InlineData("SELECT 42 AS Answer, 'ignored' AS Other UNION ALL SELECT 7, 'x'", 42L)]
    [InlineData("SELECT NULL AS Answer", null)]
    [InlineData("SELECT Id FROM Rows WHERE 1 = 0", null)]
    public async Task Query_ReturnsTheFirstColumnOfTheFirstRow(string query, object? expected)
    {
        var path = Path.Combine(Path.GetTempPath(), "dbax-single-" + Guid.NewGuid().ToString("N") + ".sqlite");
        try
        {
            using var sqlite = new DBAClientX.SQLite();
            sqlite.ExecuteNonQuery(path, "CREATE TABLE Rows (Id INTEGER PRIMARY KEY);");
            sqlite.ReturnType = ReturnType.SingleValue;

            Assert.Equal(expected, sqlite.Query(path, query));
            Assert.Equal(expected, await sqlite.QueryAsync(path, query));
        }
        finally
        {
            File.Delete(path);
            File.Delete(path + "-wal");
            File.Delete(path + "-shm");
        }
    }

    [Fact]
    public void StreamedRows_WriteOnlyTheFirstValue()
    {
        using var table = new DataTable("Rows");
        table.Columns.Add("Total", typeof(int));
        table.Columns.Add("Name", typeof(string));
        table.Rows.Add(5, "first");
        table.Rows.Add(6, "second");
        var output = new List<object?>();

        DbaXResultWriter.WriteRows(table.Rows.Cast<DataRow>(), ReturnType.SingleValue, (value, _) => output.Add(value));

        Assert.Equal(5, Assert.Single(output));
    }

    [Fact]
    public void StreamedNull_WritesNothing()
    {
        using var table = new DataTable("Rows");
        table.Columns.Add("Total", typeof(int));
        table.Rows.Add(DBNull.Value);
        var output = new List<object?>();

        DbaXResultWriter.WriteRows(table.Rows.Cast<DataRow>(), ReturnType.SingleValue, (value, _) => output.Add(value));

        Assert.Empty(output);
    }
}
