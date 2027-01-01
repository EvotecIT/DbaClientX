using System.Data;

namespace DBAClientX.PowerShell;

/// <summary>
/// Wraps an <see cref="IDataReader"/> and counts rows as the destination provider consumes them.
/// </summary>
internal sealed class CountingDataReader : IDataReader
{
    private readonly IDataReader _inner;
    private DataTable? _schemaTable;
    private bool? _firstRead;

    internal CountingDataReader(IDataReader inner)
        => _inner = inner ?? throw new ArgumentNullException(nameof(inner));

    internal long RowsRead { get; private set; }

    public object this[int i] => _inner[i];

    public object this[string name] => _inner[name];

    public int Depth => _inner.Depth;

    public bool IsClosed => _inner.IsClosed;

    public int RecordsAffected => _inner.RecordsAffected;

    public int FieldCount => _inner.FieldCount;

    public void Close() => _inner.Close();

    public void Dispose() => _inner.Dispose();

    public bool GetBoolean(int i) => _inner.GetBoolean(i);

    public byte GetByte(int i) => _inner.GetByte(i);

    public long GetBytes(int i, long fieldOffset, byte[]? buffer, int bufferoffset, int length)
        => _inner.GetBytes(i, fieldOffset, buffer, bufferoffset, length);

    public char GetChar(int i) => _inner.GetChar(i);

    public long GetChars(int i, long fieldoffset, char[]? buffer, int bufferoffset, int length)
        => _inner.GetChars(i, fieldoffset, buffer, bufferoffset, length);

    public IDataReader GetData(int i) => _inner.GetData(i);

    public string GetDataTypeName(int i) => _inner.GetDataTypeName(i);

    public DateTime GetDateTime(int i) => _inner.GetDateTime(i);

    public decimal GetDecimal(int i) => _inner.GetDecimal(i);

    public double GetDouble(int i) => _inner.GetDouble(i);

    public Type GetFieldType(int i) => _inner.GetFieldType(i);

    public float GetFloat(int i) => _inner.GetFloat(i);

    public Guid GetGuid(int i) => _inner.GetGuid(i);

    public short GetInt16(int i) => _inner.GetInt16(i);

    public int GetInt32(int i) => _inner.GetInt32(i);

    public long GetInt64(int i) => _inner.GetInt64(i);

    public string GetName(int i) => _inner.GetName(i);

    public int GetOrdinal(string name) => _inner.GetOrdinal(name);

    public DataTable? GetSchemaTable() => _schemaTable ??= _inner.GetSchemaTable();

    public string GetString(int i) => _inner.GetString(i);

    public object GetValue(int i) => _inner.GetValue(i);

    public int GetValues(object[] values) => _inner.GetValues(values);

    public bool IsDBNull(int i) => _inner.IsDBNull(i);

    public bool NextResult()
    {
        _firstRead = null;
        return _inner.NextResult();
    }

    /// <summary>Whether the result has a row. Reads the first one; the next <see cref="Read"/> returns it.</summary>
    internal bool HasRow() => _firstRead ??= _inner.Read();

    public bool Read()
    {
        var hasRow = HasRow();
        _firstRead = null;
        if (hasRow)
        {
            RowsRead++;
        }

        return hasRow;
    }
}
