using DBAClientX;
using DBAClientX.PowerShell;

namespace DbaClientX.Tests;

public class DbaXScalarWriterTests
{
    [Fact]
    public void SingleValue_WritesTheBareValue()
    {
        var written = new List<object?>();

        DbaXScalarWriter.Write(42, ReturnType.SingleValue, written.Add);

        Assert.Equal(new object?[] { 42 }, written);
    }

    [Fact]
    public void SingleValue_WritesNothingForNull()
    {
        var written = new List<object?>();

        DbaXScalarWriter.Write(null, ReturnType.SingleValue, written.Add);
        DbaXScalarWriter.Write(DBNull.Value, ReturnType.SingleValue, written.Add);

        Assert.Empty(written);
    }
}
