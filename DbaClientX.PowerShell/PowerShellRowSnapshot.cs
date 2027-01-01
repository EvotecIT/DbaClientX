using System.Collections;
using System.Collections.Specialized;
using System.Data;
using System.Linq;
using System.Management.Automation;

namespace DBAClientX.PowerShell;

/// <summary>
/// Copies the values of each pipeline row when it arrives, so an object that the caller fills again for the next row
/// does not change the rows already collected.
/// </summary>
/// <remarks>
/// Objects are kept as the property dictionary that building the DataTable needs anyway, which costs no extra memory.
/// Tables, views, readers, rows that belong to a table and nested collections are kept as they are.
/// </remarks>
internal sealed class PowerShellRowSnapshot
{
    private DataTable? _detachedSource;
    private DataTable? _detachedCopy;

    internal object? Take(object? item)
    {
        var value = PowerShellDataTableConverter.UnwrapInput(item);
        if (TabularDataTableBuilder.IsScalarValue(value))
        {
            return item;
        }

        switch (value)
        {
            case DataRow row:
                return row.RowState == DataRowState.Detached ? CopyDetachedRow(row) : item;
            case DataTable or DataView or IDataReader or DataRowView or IDataRecord:
                return item;
            case IDictionary<string, object?> dictionary:
                return new Dictionary<string, object?>(dictionary, GetComparer(dictionary));
            case Hashtable hashtable:
                return hashtable.Clone();
            case IDictionary dictionary:
                var copy = new OrderedDictionary(dictionary.Count);
                foreach (DictionaryEntry entry in dictionary)
                {
                    copy.Add(entry.Key, entry.Value);
                }

                return copy;
            case IEnumerable:
                return item;
        }

        try
        {
            var properties = PowerShellDataTableConverter.ProjectPowerShellObject(item, null);
            return properties is { Count: > 0 } ? properties : item;
        }
        catch (GetValueException)
        {
            // A getter that throws is reported when the table is built, with the cmdlet's own error handling.
            return item;
        }
    }

    private DataRow CopyDetachedRow(DataRow row)
    {
        var source = row.Table;
        // Such columns cannot be assigned; building the table reports that for the original row.
        if (source.Columns.Cast<DataColumn>().Any(static column => column.ReadOnly || column.Expression.Length > 0))
        {
            return row;
        }

        // The copy lives in a table of its own: another NewRow on the caller's table would consume its identity values.
        if (!ReferenceEquals(source, _detachedSource) || !HasSameColumns(source, _detachedCopy!))
        {
            _detachedSource = source;
            _detachedCopy = source.Clone();
        }

        var copy = _detachedCopy!.NewRow();
        copy.ItemArray = row.ItemArray;
        return copy;
    }

    /// <summary>Lets go of the table behind the copied rows. Call it once the collected rows are written.</summary>
    /// <remarks>A table keeps the values of every row it created, also of rows nobody uses any more.</remarks>
    internal void Release()
    {
        _detachedSource = null;
        _detachedCopy = null;
    }

    // ItemArray is copied by position, so the order counts as well.
    private static bool HasSameColumns(DataTable source, DataTable copy)
    {
        if (source.Columns.Count != copy.Columns.Count)
        {
            return false;
        }

        for (var index = 0; index < source.Columns.Count; index++)
        {
            var left = source.Columns[index];
            var right = copy.Columns[index];
            if (!string.Equals(left.ColumnName, right.ColumnName, StringComparison.Ordinal) ||
                left.DataType != right.DataType ||
                left.DateTimeMode != right.DateTimeMode)
            {
                return false;
            }
        }

        return true;
    }

    private static IEqualityComparer<string> GetComparer(IDictionary<string, object?> source)
    {
        if (source is Dictionary<string, object?> dictionary)
        {
            return dictionary.Comparer;
        }

        var key = source.Keys.FirstOrDefault(static name => name.ToUpperInvariant() != name.ToLowerInvariant());
        if (key == null)
        {
            return StringComparer.Ordinal;
        }

        var otherCase = key == key.ToUpperInvariant() ? key.ToLowerInvariant() : key.ToUpperInvariant();
        return source.ContainsKey(otherCase) && !source.Keys.Contains(otherCase, StringComparer.Ordinal)
            ? StringComparer.OrdinalIgnoreCase
            : StringComparer.Ordinal;
    }
}
