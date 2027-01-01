using System.Data;
using DBAClientX.PowerShell;
using Microsoft.Data.Sqlite;

namespace DbaClientX.Tests;

public class PowerShellDataTableConverterTests
{
    [Fact]
    public void ToDataTable_InputBatch_RejectsReusingCaseDistinctSchemaColumn()
    {
        using var schema = new DataTable();
        schema.Columns.Add("Name", typeof(string));
        schema.Columns.Add("name", typeof(string));
        using var source = new DataTable();
        source.Columns.Add("Name", typeof(string));
        source.Columns.Add("Extra", typeof(string));
        source.Rows.Add("kept", "must not disappear");

        Assert.Throws<ArgumentException>(() => PowerShellDataTableConverter.ToDataTable(
            new object?[] { source.Rows[0] }, "Records", schema));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ToDataTable_MixedDateTimeModes_RejectsIncompatibleSchema(bool rowViews)
    {
        using var a = new DataTable();
        using var b = new DataTable();
        a.Columns.Add("Value", typeof(DateTime)).DateTimeMode = DataSetDateTime.Utc;
        b.Columns.Add("Value", typeof(DateTime)).DateTimeMode = DataSetDateTime.Local;
        a.Rows.Add(new DateTime(2026, 9, 27, 12, 0, 0));
        b.Rows.Add(new DateTime(2026, 9, 27, 13, 0, 0));
        var inputs = rowViews ? new object?[] { a.DefaultView[0], b.DefaultView[0] } : new object?[] { a.Rows[0], b.Rows[0] };
        Assert.Throws<ArgumentException>(() => PowerShellDataTableConverter.ToDataTable(inputs));
    }

    [Fact]
    public void ToDataTable_ExpandsSingleEnumerableInput()
    {
        var rows = new[]
        {
            new ConverterRow { Id = 1, Name = "Alpha" },
            new ConverterRow { Id = 2, Name = "Beta" }
        };

        var table = PowerShellDataTableConverter.ToDataTable(new object?[] { rows }, "Records");

        Assert.Equal(typeof(int), table.Columns["Id"]!.DataType);
        Assert.Equal(typeof(string), table.Columns["Name"]!.DataType);
        Assert.Equal(2, table.Rows.Count);
        Assert.Equal("Beta", table.Rows[1]["Name"]);
    }

    [Fact]
    public void ToDataTable_DiscoversColumnsAcrossDictionaryRows()
    {
        var table = PowerShellDataTableConverter.ToDataTable(new object?[]
        {
            new Dictionary<string, object?>(StringComparer.Ordinal) { ["Name"] = "Alpha" },
            new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase)
            {
                ["name"] = "Beta",
                ["Age"] = 42
            }
        }, "Records");

        Assert.Equal(new[] { "Name", "Age" }, table.Columns.Cast<DataColumn>().Select(column => column.ColumnName));
        Assert.Equal("Beta", table.Rows[1]["Name"]);
        Assert.Equal(42, table.Rows[1]["Age"]);
    }

    [Fact]
    public void ToDataTable_ReturnsDirectDataTableInput()
    {
        var source = new DataTable("Source");
        source.Columns.Add("Name", typeof(string));
        source.Rows.Add("Alpha");

        var table = PowerShellDataTableConverter.ToDataTable(new object?[] { source }, "Records");

        Assert.Same(source, table);
        Assert.Equal("Alpha", table.Rows[0]["Name"]);
    }

    [Fact]
    public void ToDataTable_PreservesDataRecordFieldTypes()
    {
        using var source = new DataTable();
        source.Columns.Add("Id", typeof(int));
        source.Columns.Add("Score", typeof(decimal));
        source.Columns.Add("CreatedUtc", typeof(DateTime));
        source.Rows.Add(1, 12.5m, new DateTime(2026, 6, 27, 12, 0, 0, DateTimeKind.Utc));

        using var reader = source.CreateDataReader();
        Assert.True(reader.Read());

        var table = PowerShellDataTableConverter.ToDataTable(new object?[] { reader, reader }, "Records");

        Assert.Equal(typeof(int), table.Columns["Id"]!.DataType);
        Assert.Equal(typeof(decimal), table.Columns["Score"]!.DataType);
        Assert.Equal(typeof(DateTime), table.Columns["CreatedUtc"]!.DataType);
        Assert.Equal(1, table.Rows[0]["Id"]);
        Assert.Equal(12.5m, table.Rows[0]["Score"]);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ToDataTable_ReaderColumnWithMixedNumbers_KeepsEveryValue(bool asRecords)
    {
        using var connection = new SqliteConnection("Data Source=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT 1 AS Value UNION ALL SELECT 2.5";
        using var reader = command.ExecuteReader();

        // PowerShell hands a piped reader over as one record per row.
        var input = asRecords ? reader.Cast<object?>().ToArray() : new object?[] { reader };
        var table = PowerShellDataTableConverter.ToDataTable(input, "Records");

        Assert.Equal(new object[] { 1L, 2.5d }, table.Rows.Cast<DataRow>().Select(row => row["Value"]));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(0)]
    public void ToDataTable_ReaderStartingWithAResultWithoutColumns_ReadsTheFirstResultWithColumns(int rows)
    {
        using var noResult = new DataTable();
        using var result = new DataTable();
        result.Columns.Add("Id", typeof(int));
        for (var id = 1; id <= rows; id++) result.Rows.Add(id);
        using var later = new DataTable();
        later.Columns.Add("Other", typeof(int));
        later.Rows.Add(9);
        using var reader = new DataTableReader(new[] { noResult, result, later });

        var table = PowerShellDataTableConverter.ToDataTable(new object?[] { reader }, "Records");

        Assert.Equal("Id", Assert.Single(table.Columns.Cast<DataColumn>()).ColumnName);
        Assert.Equal(rows, table.Rows.Count);
    }

    private sealed class ConverterRow
    {
        public int Id { get; set; }

        public string Name { get; set; } = string.Empty;
    }
}
