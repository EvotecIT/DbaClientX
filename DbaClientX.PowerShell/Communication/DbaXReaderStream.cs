using System.Data;
using System.Data.Common;
using System.Threading;

namespace DBAClientX.PowerShell;

/// <summary>
/// Streams rows from an open provider reader one at a time. Windows PowerShell 5.1 hosts the .NET Framework build,
/// where the providers expose readers but no async row enumeration, so <c>-Stream</c> reads through this instead.
/// </summary>
internal static class DbaXReaderStream
{
    /// <summary>Opens the reader, writes its rows and disposes it, including when the pipeline stops early.</summary>
    internal static async Task WriteAsync(
        Func<Task<DbaDataReader>> open,
        ReturnType returnType,
        Action<object?, bool> writeObject,
        CancellationToken cancellationToken)
    {
        var reader = await open().ConfigureAwait(false);
        try
        {
            Write(reader, returnType, writeObject, cancellationToken);
        }
        finally
        {
            reader.Dispose();
        }
    }

    /// <summary>
    /// Writes the reader's results in the requested shape. Rows and PSObjects come from the first result, a DataTable
    /// holds the first result and a DataSet holds every result.
    /// </summary>
    internal static void Write(DbDataReader reader, ReturnType returnType, Action<object?, bool> writeObject, CancellationToken cancellationToken)
    {
        if (returnType == ReturnType.PSObject)
        {
            var columnNames = PSObjectConverter.GetUniqueColumnNames(reader);
            var values = new object[columnNames.Length];
            while (reader.Read())
            {
                cancellationToken.ThrowIfCancellationRequested();
                writeObject(PSObjectConverter.DataRecordToPSObject(reader, columnNames, values), false);
            }

            return;
        }

        if (returnType == ReturnType.SingleValue)
        {
            if (reader.Read() && reader.FieldCount > 0 && !reader.IsDBNull(0))
            {
                writeObject(reader.GetValue(0), false);
            }

            return;
        }

        if (returnType == ReturnType.DataTable)
        {
            // Aggregate shapes are buffered on every edition; reading them here keeps the schema of an empty result.
            writeObject(ReadTable(reader, "Table0", cancellationToken), false);
            return;
        }

        if (returnType == ReturnType.DataSet)
        {
            var set = new DataSet();
            do
            {
                set.Tables.Add(ReadTable(reader, "Table" + set.Tables.Count.ToString(System.Globalization.CultureInfo.InvariantCulture), cancellationToken));
            }
            while (reader.NextResult());

            writeObject(set, false);
            return;
        }

        foreach (var row in ReadRows(reader, cancellationToken))
        {
            writeObject(row, false);
        }
    }

    private static DataTable ReadTable(DbDataReader reader, string tableName, CancellationToken cancellationToken)
    {
        var columnNames = PSObjectConverter.GetUniqueColumnNames(reader);
        var table = CreateTable(tableName, columnNames, reader.GetFieldType);
        var values = new object[columnNames.Length];
        while (reader.Read())
        {
            cancellationToken.ThrowIfCancellationRequested();
            ReadValues(reader, values);
            if (!Fits(table, values))
            {
                var widened = CreateTable(tableName, columnNames, static _ => typeof(object));
                foreach (DataRow existing in table.Rows)
                {
                    widened.Rows.Add(existing.ItemArray);
                }

                table = widened;
            }

            table.Rows.Add(values);
        }

        return table;
    }

    /// <summary>
    /// Reads rows that each belong to their own table, so a row the pipeline has finished with can be collected and
    /// memory stays flat. Columns start with the reader's declared types; providers such as SQLite can return values
    /// of another type, and then that row and the rest use untyped columns.
    /// </summary>
    private static IEnumerable<DataRow> ReadRows(DbDataReader reader, CancellationToken cancellationToken)
    {
        var columnNames = PSObjectConverter.GetUniqueColumnNames(reader);
        var schema = CreateTable("Table0", columnNames, reader.GetFieldType);
        var values = new object[columnNames.Length];
        while (reader.Read())
        {
            cancellationToken.ThrowIfCancellationRequested();
            ReadValues(reader, values);
            if (!Fits(schema, values))
            {
                schema = CreateTable("Table0", columnNames, static _ => typeof(object));
            }

            var table = schema.Clone();
            var row = table.NewRow();
            row.ItemArray = values;
            yield return row;
        }
    }

    private static void ReadValues(DbDataReader reader, object[] values)
    {
        for (var i = 0; i < values.Length; i++)
        {
            values[i] = reader.IsDBNull(i) ? DBNull.Value : reader.GetValue(i);
        }
    }

    /// <summary>True when every value can be stored without conversion, so no value is silently rounded or reformatted.</summary>
    private static bool Fits(DataTable table, object[] values)
    {
        for (var i = 0; i < values.Length; i++)
        {
            var type = table.Columns[i].DataType;
            if (type != typeof(object) && values[i] is not DBNull && values[i].GetType() != type)
            {
                return false;
            }
        }

        return true;
    }

    private static DataTable CreateTable(string tableName, string[] columnNames, Func<int, Type> getType)
    {
        var table = new DataTable(tableName);
        for (var i = 0; i < columnNames.Length; i++)
        {
            table.Columns.Add(columnNames[i], getType(i) ?? typeof(object));
        }

        return table;
    }
}
