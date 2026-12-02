using DBAClientX;
using Xunit;

namespace DbaClientX.Tests;

public class SqlServerBatchSplitTests
{
    [Fact]
    public void SplitBatches_ScriptWithoutSeparator_ReturnsOneBatch()
    {
        var batches = SqlServer.SplitBatches("SELECT 1;\nSELECT 2;");

        Assert.Equal(new[] { "SELECT 1;\nSELECT 2;" }, batches);
    }

    [Fact]
    public void SplitBatches_SeparatorLines_SplitAndDropEmptyBatches()
    {
        var script = "CREATE TABLE t (id int);\r\ngo\r\n\r\nGO -- nothing here\r\nINSERT t VALUES (1);\r\n  Go  \r\n";

        var batches = SqlServer.SplitBatches(script);

        Assert.Equal(2, batches.Count);
        Assert.Equal("CREATE TABLE t (id int);", batches[0]);
        Assert.Equal("INSERT t VALUES (1);", batches[1].Trim());
    }

    [Fact]
    public void SplitBatches_RepeatCount_RepeatsBatch()
    {
        var batches = SqlServer.SplitBatches("INSERT t DEFAULT VALUES;\nGO 3\nSELECT 1;");

        Assert.Equal(4, batches.Count);
        Assert.Equal("INSERT t DEFAULT VALUES;", batches[2]);
        Assert.Equal("SELECT 1;", batches[3].Trim());
    }

    [Theory]
    [InlineData("SELECT 'a\nGO\nb';")]
    [InlineData("SELECT 1 /* block\nGO\n /* nested */ still comment\nGO\n*/;")]
    [InlineData("SELECT [x\nGO\n] FROM t;")]
    [InlineData("SELECT 1 AS GO;")]
    [InlineData("EXEC dbo.GO;")]
    [InlineData("SELECT 1;\nGO GO")]
    public void SplitBatches_GoThatIsNotASeparator_StaysInBatch(string script)
    {
        var batches = SqlServer.SplitBatches(script);

        Assert.Single(batches);
    }

    [Fact]
    public void SplitBatches_OnlyCommentsAndSeparators_ReturnsNoBatches()
    {
        Assert.Empty(SqlServer.SplitBatches("-- header\nGO\n/* note */\nGO"));
    }
}
