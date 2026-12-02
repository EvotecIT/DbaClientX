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

    /// <summary>Writes every row of the reader's current result in the requested shape.</summary>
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

        if (returnType == ReturnType.DataTable || returnType == ReturnType.DataSet)
        {
            // Aggregate shapes are buffered on every edition; reading them here keeps the schema of an empty result.
            var table = ReadTable(reader, cancellationToken);
            if (returnType == ReturnType.DataTable)
            {
                writeObject(table, false);
                return;
            }

            var set = new DataSet();
            set.Tables.Add(table);
            writeObject(set, false);
            return;
        }

        foreach (var row in ReadRows(reader, cancellationToken))
        {
            writeObject(row, false);
        }
    }

    private static DataTable ReadTable(DbDataReader reader, CancellationToken cancellationToken)
    {
        var columnNames = PSObjectConverter.GetUniqueColumnNames(reader);
        var table = CreateTable(columnNames, reader.GetFieldType);
        var untyped = false;
        var values = new object[columnNames.Length];
        while (reader.Read())
        {
            cancellationToken.ThrowIfCancellationRequested();
            for (var i = 0; i < values.Length; i++)
            {
                values[i] = reader.IsDBNull(i) ? DBNull.Value : reader.GetValue(i);
            }

            try
            {
                table.Rows.Add(values);
            }
            catch (Exception ex) when (!untyped && IsTypeMismatch(ex))
            {
                untyped = true;
                var widened = CreateTable(columnNames, static _ => typeof(object));
                foreach (DataRow existing in table.Rows)
                {
                    widened.Rows.Add(existing.ItemArray);
                }

                table = widened;
                table.Rows.Add(values);
            }
        }

        return table;
    }

    private static bool IsTypeMismatch(Exception ex)
        => ex is ArgumentException || ex is InvalidCastException || ex is FormatException;

    /// <summary>
    /// Reads detached rows so memory stays flat. Columns start with the reader's declared types; providers such as
    /// SQLite can return values of another type, and then the remaining rows use untyped columns.
    /// </summary>
    private static IEnumerable<DataRow> ReadRows(DbDataReader reader, CancellationToken cancellationToken)
    {
        var columnNames = PSObjectConverter.GetUniqueColumnNames(reader);
        var table = CreateTable(columnNames, reader.GetFieldType);
        var untyped = false;
        var values = new object[columnNames.Length];
        while (reader.Read())
        {
            cancellationToken.ThrowIfCancellationRequested();
            for (var i = 0; i < values.Length; i++)
            {
                values[i] = reader.IsDBNull(i) ? DBNull.Value : reader.GetValue(i);
            }

            DataRow row;
            try
            {
                row = table.NewRow();
                row.ItemArray = values;
            }
            catch (Exception ex) when (!untyped && IsTypeMismatch(ex))
            {
                untyped = true;
                table = CreateTable(columnNames, static _ => typeof(object));
                row = table.NewRow();
                row.ItemArray = values;
            }

            yield return row;
        }
    }

    private static DataTable CreateTable(string[] columnNames, Func<int, Type> getType)
    {
        var table = new DataTable("Table0");
        for (var i = 0; i < columnNames.Length; i++)
        {
            table.Columns.Add(columnNames[i], getType(i) ?? typeof(object));
        }

        return table;
    }
}
