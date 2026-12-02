using System.Data;

namespace DBAClientX.PowerShell;

/// <summary>Writes a scalar result in the shape <see cref="ReturnType"/> selects, the same way for every provider.</summary>
internal static class DbaXScalarWriter
{
    internal static void Write(object? result, ReturnType returnType, Action<object?> writeObject)
    {
        switch (returnType)
        {
            case ReturnType.DataTable:
                writeObject(CreateTable(result));
                break;
            case ReturnType.DataSet:
                var set = new DataSet();
                set.Tables.Add(CreateTable(result));
                writeObject(set);
                break;
            case ReturnType.SingleValue:
                // The bare value, or nothing when it is NULL, like Invoke-DbaXQuery -As SingleValue.
                if (result is not null and not DBNull)
                {
                    writeObject(result);
                }
                break;
            case ReturnType.PSObject:
                var value = new PSObject();
                value.Members.Add(new PSNoteProperty("Value", result));
                writeObject(value);
                break;
            default:
                writeObject(CreateTable(result).Rows[0]);
                break;
        }
    }

    private static DataTable CreateTable(object? result)
    {
        var table = new DataTable();
        table.Columns.Add("Value", result?.GetType() ?? typeof(object));
        var row = table.NewRow();
        row[0] = result ?? DBNull.Value;
        table.Rows.Add(row);
        return table;
    }
}
