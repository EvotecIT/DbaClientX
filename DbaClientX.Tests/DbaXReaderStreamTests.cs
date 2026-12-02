using System.Data;
using DBAClientX;
using DBAClientX.PowerShell;
using Microsoft.Data.Sqlite;

namespace DbaClientX.Tests;

public class DbaXReaderStreamTests
{
    [Fact]
    public void DataSet_HoldsEveryResult()
    {
        var output = Run("SELECT 1 AS a; SELECT 'x' AS b;", ReturnType.DataSet);

        var set = Assert.IsType<DataSet>(Assert.Single(output));
        Assert.Equal(2, set.Tables.Count);
        Assert.Equal("a", set.Tables[0].Columns[0].ColumnName);
        Assert.Equal("x", set.Tables[1].Rows[0]["b"]);
    }

    [Theory]
    [InlineData(ReturnType.DataRow)]
    [InlineData(ReturnType.DataTable)]
    public void MixedSqliteValues_KeepTheirValues(ReturnType returnType)
    {
        var output = Run("SELECT 1 AS v UNION ALL SELECT 1.5;", returnType);

        var values = returnType == ReturnType.DataTable
            ? Assert.IsType<DataTable>(Assert.Single(output)).Rows.Cast<DataRow>().Select(r => r["v"]).ToArray()
            : output.Cast<DataRow>().Select(r => r["v"]).ToArray();
        Assert.Equal(new object[] { 1L, 1.5d }, values);
    }

    [Fact]
    public void Rows_DoNotShareATable()
    {
        var rows = Run("SELECT 1 AS v UNION ALL SELECT 2;", ReturnType.DataRow).Cast<DataRow>().ToArray();

        Assert.Equal(2, rows.Length);
        Assert.NotSame(rows[0].Table, rows[1].Table);
        Assert.Equal(typeof(long), rows[1].Table.Columns["v"]!.DataType);
    }

    private static List<object?> Run(string sql, ReturnType returnType)
    {
        using var connection = new SqliteConnection("Data Source=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        var output = new List<object?>();
        DbaXReaderStream.Write(reader, returnType, (o, _) => output.Add(o), CancellationToken.None);
        return output;
    }
}
