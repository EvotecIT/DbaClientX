using System.Collections;
using System.Data;
using System.Linq;
using System.Management.Automation;

namespace DBAClientX.PowerShell;

/// <summary>
/// Converts common PowerShell pipeline inputs into <see cref="DataTable"/> instances for provider bulk APIs.
/// </summary>
internal static class PowerShellDataTableConverter
{
    internal static object? UnwrapInput(object? item) => Unwrap(item);

    internal static DataTable ToDataTable(IReadOnlyList<object?> input, string? tableName = null)
    {
        var table = TabularDataTableBuilder.FromItems(input, new TabularDataOptions
        {
            TableName = tableName,
            CopyExistingDataTable = false,
            PreserveNullRows = true,
            ColumnDiscoveryMode = TabularColumnDiscoveryMode.AllRows,
            UnwrapValue = Unwrap,
            NormalizeValue = PowerShellHelpers.UnwrapPowerShellObject,
            ProjectObject = ProjectPowerShellObject
        });
        return NormalizeWrappedCells(table);
    }

    // Existing tables and rows can carry PSObjects in object columns. Keep the original table
    // when it is already provider-ready, and copy it before changing any caller-owned values.
    private static DataTable NormalizeWrappedCells(DataTable table)
    {
        var objectColumns = table.Columns.Cast<DataColumn>()
            .Where(static column => column.DataType == typeof(object) && column.Expression.Length == 0)
            .ToArray();
        if (!objectColumns.Any(column => table.Rows.Cast<DataRow>().Any(row =>
                row.HasVersion(DataRowVersion.Current) &&
                (row[column, DataRowVersion.Current] is PSObject || row[column] is PSObject))))
        {
            return table;
        }

        var copy = table.Copy();
        try
        {
            var editableColumns = table.Columns.Cast<DataColumn>()
                .Where(static column => column.Expression.Length == 0)
                .ToArray();
            foreach (var column in editableColumns)
            {
                copy.Columns[column.Ordinal].ReadOnly = false;
            }

            for (var index = 0; index < table.Rows.Count; index++)
            {
                var row = table.Rows[index];
                if (!row.HasVersion(DataRowVersion.Current))
                {
                    continue;
                }

                var copyRow = copy.Rows[index];
                foreach (var column in objectColumns)
                {
                    if (row[column, DataRowVersion.Current] is PSObject wrapped)
                    {
                        copyRow[column.Ordinal] = wrapped.BaseObject;
                    }
                }

                if (row.HasVersion(DataRowVersion.Proposed))
                {
                    // Copy() omits pending edits, which provider bulk writers read through the default row indexer.
                    copyRow.BeginEdit();
                    foreach (var column in editableColumns)
                    {
                        var value = row[column, DataRowVersion.Proposed];
                        copyRow[column.Ordinal] = column.DataType == typeof(object) && value is PSObject wrapped
                            ? wrapped.BaseObject
                            : value;
                    }
                }
            }

            foreach (var column in editableColumns)
            {
                copy.Columns[column.Ordinal].ReadOnly = column.ReadOnly;
            }

            return copy;
        }
        catch
        {
            copy.Dispose();
            throw;
        }
    }

    /// <summary>Converts one bounded batch, preserving the first batch's column order and types without coercing later non-null values.</summary>
    internal static DataTable ToDataTable(IReadOnlyList<object?> input, string tableName, DataTable? schema)
    {
        var table = ToDataTable(input, tableName);
        if (schema == null) return table;
        using (table)
        {
            if (table.Columns.Count != schema.Columns.Count)
                throw new ArgumentException("Input batch columns must match the first batch. Use consistent rows or omit InputBatchSize.");

            var matchedColumns = new HashSet<DataColumn>();
            var sourceColumns = new List<DataColumn>();
            foreach (DataColumn expected in schema.Columns)
            {
                var column = table.Columns[expected.ColumnName];
                if (column == null || !matchedColumns.Add(column) ||
                    (column.DataType != expected.DataType && table.Rows.Cast<DataRow>().Any(row => !row.IsNull(column))) ||
                    (column.DataType == typeof(DateTime) && column.DateTimeMode != expected.DateTimeMode))
                {
                    throw new ArgumentException("Input batch column names and types must match the first batch. Use consistent rows or omit InputBatchSize.");
                }
                sourceColumns.Add(column);
            }

            var aligned = schema.Clone();
            try
            {
                foreach (DataRow source in table.Rows)
                {
                    var row = aligned.NewRow();
                    for (var index = 0; index < sourceColumns.Count; index++) row[index] = source[sourceColumns[index]];
                    aligned.Rows.Add(row);
                }
                return aligned;
            }
            catch
            {
                aligned.Dispose();
                throw;
            }
        }
    }

    internal static IReadOnlyDictionary<string, object?>? ProjectPowerShellObject(object? item, IReadOnlyList<string>? _)
    {
        if (item is PSObject psObject &&
            psObject.BaseObject is not DataTable &&
            psObject.BaseObject is not DataView &&
            psObject.BaseObject is not IDataReader &&
            psObject.BaseObject is not DataRow &&
            psObject.BaseObject is not DataRowView &&
            psObject.BaseObject is not IDataRecord &&
            psObject.BaseObject is not IDictionary &&
            !TabularDataTableBuilder.IsScalarValue(psObject.BaseObject))
        {
            return GetPSObjectProperties(psObject);
        }

        if (item is not PSObject && item is not IDictionary && !TabularDataTableBuilder.IsScalarValue(item))
        {
            var projected = GetPSObjectProperties(PSObject.AsPSObject(item));
            return projected.Count == 0 ? null : projected;
        }

        return null;
    }

    private static Dictionary<string, object?> GetPSObjectProperties(PSObject psObject)
    {
        var result = new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
        foreach (var property in psObject.Properties.Where(static property =>
                     (property.MemberType == PSMemberTypes.NoteProperty ||
                      property.MemberType == PSMemberTypes.Property) &&
                     !string.IsNullOrWhiteSpace(property.Name)))
        {
            result[property.Name] = property.Value;
        }

        return result;
    }

    private static object? Unwrap(object? item)
    {
        if (item is not PSObject psObject)
        {
            return item;
        }

        return psObject.BaseObject is DataTable or DataView or IDataReader or DataRow or DataRowView or IDataRecord or IDictionary or IEnumerable ||
               TabularDataTableBuilder.IsScalarValue(psObject.BaseObject)
            ? psObject.BaseObject
            : psObject;
    }
}
