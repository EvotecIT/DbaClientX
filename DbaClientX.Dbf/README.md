# DBAClientX.Dbf

Read dBASE, FoxPro and Visual FoxPro (DBF/xBase) tables and their DBT/FPT memo files through a forward-only `DbDataReader`.

[![NuGet](https://img.shields.io/nuget/v/DBAClientX.Dbf)](https://www.nuget.org/packages/DBAClientX.Dbf) [![Downloads](https://img.shields.io/nuget/dt/DBAClientX.Dbf)](https://www.nuget.org/packages/DBAClientX.Dbf)

Part of [DbaClientX](https://github.com/EvotecIT/DbaClientX). It is a standalone file reader: no ODBC driver, database server, SQL provider or `DBAClientX.Core` dependency. Targets `netstandard2.0`, `net472` (built on Windows only), `net8.0` and `net10.0`; `netstandard2.0` and `net472` use `System.Text.Encoding.CodePages` for the legacy code pages. It only reads: it does not write DBF files, follow indexes or interpret embedded objects.

## Install

```powershell
dotnet add package DBAClientX.Dbf
```

## Quick start

```csharp
using DBAClientX.Dbf;

using var reader = DbfDataReader.Open("customers.dbf");
foreach (var column in reader.Schema.Columns)
{
    Console.WriteLine($"{column.Name} {column.NativeType}({column.Length},{column.DecimalCount}) -> {column.DataType.Name}");
}

while (reader.Read())
{
    Console.WriteLine(reader["NAME"]);
}
```

`Open(path)` also opens a same-stem `.dbt`/`.DBT` or `.fpt`/`.FPT` memo file when one exists, and the reader owns both files.

## Read schema and rows

`Schema` describes the table before any row is read: `Dialect`, `VersionByte`, `RecordCount`, `LanguageDriver`, `EncodingName`, `HasIndex`, `HasDatabaseBacklink`, and per column `Name`, `NativeType`, `Length`, `DecimalCount`, `DataType`, `IsNullable` and `IsMemo`.

Because it is a standard `DbDataReader`, `GetSchemaTable()`, `DataTable.Load(reader)` and anything that consumes an `IDataReader` work as usual. Typed getters return the declared CLR type and do not round or convert numeric values.

- Deleted records are skipped by default. Set `IncludeDeletedRecords` to include them and check `IsDeleted`. `SourceRecordNumber` is the one-based physical record number, counting skipped records.
- Blank numeric, date and unknown logical values return `DBNull.Value`. Empty character fields and unreferenced memos return empty strings or byte arrays. Visual FoxPro nullable fields return `DBNull.Value` from the `_NullFlags` bitmap.
- Text numeric fields (`N`) are limited to 20 bytes and read as `decimal`; floating fields (`F`) as `double`. Visual FoxPro currency keeps its four decimal places. Dates and datetimes use `DateTimeKind.Unspecified`.

## Read asynchronously

```csharp
using var reader = await DbfDataReader.OpenAsync("customers.dbf",
    new DbfReadOptions { MaxRecords = 100_000 }, cancellationToken);
while (await reader.ReadAsync(cancellationToken))
{
    Console.WriteLine(reader.GetString(0));
}
```

`ReadAsync` uses asynchronous table I/O. Memo getters use bounded synchronous I/O. A canceled call that has not started I/O leaves the current row readable.

## Supported formats

| Table profile | Version bytes | Fields |
| --- | --- | --- |
| dBASE III compatible | `03`, `83` | Character `C`, numeric `N`, floating `F`, date `D`, logical `L`; `83` adds text memo `M` through DBT |
| FoxPro 2 with memos | `F5` | `C`, `N`, `F`, `D`, `L`, FPT memo `M`, general/picture `G`/`P` as raw bytes |
| Visual FoxPro | `30`, `31`, `32` | The above plus integer `I`, double `B`, currency `Y`, datetime `T`, binary `C`/`M`, and nullable fields through `_NullFlags` |

A recognized version byte does not mean every field of that generation is supported. Varchar, varbinary, blob, unsupported system fields, dBASE IV/7 memo layouts, encrypted files and incomplete transactions fail with a clear error. Autoincrement values are read as integers. General, picture and binary memo values are returned as bytes and never interpreted, and indexes and database backlinks are reported in the schema but never opened.

## Read from streams

```csharp
using var reader = DbfDataReader.Open(tableStream,
    new DbfReadOptions { MaxInputBytes = 16 * 1024 * 1024, LeaveOpen = true },
    memoStream, cancellationToken);
```

Stream opens start at each stream's current position. The table stream can be non-seekable; a memo stream must be readable and seekable. `LeaveOpen` defaults to `true` for both streams. Options are copied when the reader opens, and the reader is not thread-safe.

Without a memo file, the schema and ordinary columns still read; reading a nonempty memo then throws `InvalidDataException`.

## Encodings

The language-driver byte in the header selects a strict decoder; driver `0` is ASCII. An unknown driver requires `DbfReadOptions.Encoding`, which overrides the header when set. Invalid byte sequences throw instead of being replaced. The package never registers a global encoding provider or guesses a locale.

## Limits

`DbfReadOptions` bounds every input:

| Option | Default |
| --- | --- |
| `MaxInputBytes` | 64 MiB of table storage |
| `MaxMemoFileBytes` | 64 MiB of memo file |
| `MaxMemoBytes` | 8 MiB per memo value |
| `MaxTotalMemoBytes` | 32 MiB of memo values read through one reader |
| `MaxRecords` | 1,000,000 physical records |
| `MaxFields` | 255 fields |

Repeated getters for one field reuse the current row's cache, but the same memo referenced from different rows counts again toward `MaxTotalMemoBytes`. After a partial read or a malformed value the reader is faulted and cannot continue.

## Testing

The tests use fictional fixtures produced with `dbf 0.99.11` and independently decoded with `dbfread 2.0.7`; the generator, inputs, expected records and SHA-256 manifest are in the [fixture directory](https://github.com/EvotecIT/DbaClientX/tree/master/DbaClientX.Dbf.Tests/Fixtures). Further tests cover `DataTable` loading, sync and async reading, stream positions and ownership, cancellation, strict encodings, truncated files and the limits above. They do not establish compatibility with every original dBASE or FoxPro application, or NativeAOT support.

## See also

- [DbaClientX on GitHub](https://github.com/EvotecIT/DbaClientX)
- [.NET guide](https://github.com/EvotecIT/DbaClientX/blob/master/docs/dotnet-guide.md)
- [Data movement](https://github.com/EvotecIT/DbaClientX/blob/master/docs/data-movement.md), for loading the rows into a database with the DbaClientX providers
